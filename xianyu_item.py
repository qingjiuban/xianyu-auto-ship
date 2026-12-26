"""闲鱼平台商品详情与编辑（学习自 zhinianboke/xianyu-auto-reply）。

GH 的核心逻辑（common/services/xianyu_item_edit_service.py）：
1. 商品信息归平台所有，本地表只是「镜像」；本地发货配置归本系统所有，两者必须分开。
2. 编辑平台商品要先拉 editdetail 拿快照，edit 是**全量覆盖式提交**，
   未改动的图片/视频/所在地/运费/类目/属性必须原样回传，不能用过期数据覆盖。
3. 提交成功后必须重新同步该账号商品，保证本地列表与平台一致。
4. 鱼小铺编辑走 mtop.idle.pc.backend.idleitem.*（带 idle_site_biz_code=COMMONPRO，
   载荷包在 inputJson 里）；普通个人号走 mtop.idle.pc.idleitem.*（载荷直接作为 data）。

实测补充（本项目账号为个人号）：
- 个人号 editdetail / edit 可用，但**平台会把售罄商品库存补成 1 并把 itemStatus 置 0**，
  这是平台行为，GH 也提示过 edit 是全量覆盖。因此提交前必须显式确认，
  并且只提交用户真正改动的字段，不做静默写平台。
- 订单/评价接口带 COMMONPRO 头会报无权限，只有鱼小铺商品搜索/编辑才需要该头。
"""
from __future__ import annotations

import json
import time

from xianyu_api import mtop_call, parse_cookie

PERSONAL_DETAIL_API = "mtop.idle.pc.idleitem.editdetail"
PERSONAL_EDIT_API = "mtop.idle.pc.idleitem.edit"
SELLER_DETAIL_API = "mtop.idle.pc.backend.idleitem.editdetail"
SELLER_EDIT_API = "mtop.idle.pc.backend.idleitem.edit"

WWW_ORIGIN = "https://www.goofish.com"
WWW_REFERER = "https://www.goofish.com/"
PUBLISH_REFERER = "https://www.goofish.com/publish"
SELLER_ORIGIN = "https://seller.goofish.com"
SELLER_REFERER = "https://seller.goofish.com/?site=COMMONPRO"
SELLER_HEADERS = {"idle_site_biz_code": "COMMONPRO", "idle_user_group_member_id": ""}

_SHIPPING_LABEL = {
    "free": "包邮", "fixed": "一口价运费", "distance": "按距离计费",
    "template": "运费模板", "none": "无需邮寄",
}


def _b(v) -> bool:
    return str(v).strip().lower() in ("true", "1", "yes", "on")


def _i(v, default=0) -> int:
    try:
        return int(float(v))
    except (TypeError, ValueError):
        return default


def _t(v) -> str:
    return str(v).strip() if v is not None else ""


def _cent(v) -> str:
    """元 → 分（字符串），平台 editdetail / edit 的价格单位是分。"""
    try:
        n = round(float(v) * 100)
    except (TypeError, ValueError):
        return "0"
    return str(max(0, n))


def _yuan(v) -> float:
    try:
        return round(float(v) / 100, 2)
    except (TypeError, ValueError):
        return 0.0


def shipping_method_from_post_fee(post_fee: dict) -> str:
    """从平台运费结构反推发货方式（GH: xianyu_item_snapshot）。"""
    if not isinstance(post_fee, dict):
        return "free"
    if not _b(post_fee.get("canFreeShipping")) and not _b(post_fee.get("supportFreight")):
        return "none"
    template = _t(post_fee.get("templateId")) or _t(post_fee.get("idleTemplateId"))
    if template and template != "0" and template != "-100":
        return "template"
    if template == "-100":
        return "distance"
    if _i(post_fee.get("postPriceInCent")) > 0:
        return "fixed"
    return "free"


def map_detail(detail: dict) -> dict:
    """把平台 editdetail 原始详情转成编辑表单（价格单位：元）。"""
    text = detail.get("itemTextDTO") if isinstance(detail.get("itemTextDTO"), dict) else {}
    price = detail.get("itemPriceDTO") if isinstance(detail.get("itemPriceDTO"), dict) else {}
    cat = detail.get("itemCatDTO") if isinstance(detail.get("itemCatDTO"), dict) else {}
    addr = detail.get("itemAddrDTO") if isinstance(detail.get("itemAddrDTO"), dict) else {}
    fee = detail.get("itemPostFeeDTO") if isinstance(detail.get("itemPostFeeDTO"), dict) else {}

    images, videos = [], []
    for e in (detail.get("imageInfoDOList") or []):
        if not isinstance(e, dict) or not _t(e.get("url")):
            continue
        if _i(e.get("type")) == 0:
            images.append(_t(e["url"]))
        else:
            videos.append(e)

    price_yuan = _yuan(price.get("priceInCent"))
    orig_yuan = _yuan(price.get("origPriceInCent"))
    # 划线价低于售价没有意义，GH 不回填这种情况
    if orig_yuan and price_yuan and orig_yuan <= price_yuan:
        orig_yuan = 0.0
    method = shipping_method_from_post_fee(fee)
    return {
        "item_id": _t(detail.get("itemId")),
        "title": _t(text.get("title")),
        "description": _t(text.get("desc")),
        "price": price_yuan,
        "original_price": orig_yuan,
        "images": images,
        "videos": len(videos),
        "quantity": _i(detail.get("quantity")),
        "category_name": _t(cat.get("catName")),
        "address": _t(addr.get("poiName")) or _t(addr.get("city")),
        "shipping_method": method,
        "shipping_label": _SHIPPING_LABEL.get(method, method),
        "postage": _yuan(fee.get("postPriceInCent")),
        "support_pickup": _b(fee.get("onlyTakeSelf")),
        "item_status": _t(detail.get("itemStatus")),
        "stuff_status": _t(detail.get("stuffStatus")),
        "has_sku": bool(detail.get("itemSkuList")),
    }


def fetch_detail(cookie_str: str, item_id: str) -> dict:
    """拉取平台商品编辑详情（个人号优先，鱼小铺回落）。

    返回 {ok, detail, form, kind, cookie_str, error}
    """
    item_id = _t(item_id)
    if not item_id:
        return {"ok": False, "error": "缺少闲鱼商品 ID", "cookie_str": cookie_str}
    res = mtop_call(cookie_str, PERSONAL_DETAIL_API, {"itemId": item_id},
                    origin=WWW_ORIGIN, referer=WWW_REFERER, spm="a21ybx.item.0.0")
    if res.get("ok"):
        detail = (res.get("data") or {}).get("data") or {}
        if isinstance(detail, dict) and _t(detail.get("itemId")):
            return {"ok": True, "detail": detail, "form": map_detail(detail),
                    "kind": "personal", "cookie_str": res.get("cookie_str", cookie_str)}
    personal_err = res.get("error", "")
    # 鱼小铺账号：个人号详情不可用时用卖家后台接口（带 COMMONPRO）
    res2 = mtop_call(cookie_str, SELLER_DETAIL_API, {"itemId": item_id},
                     origin=SELLER_ORIGIN, referer=SELLER_REFERER,
                     spm="a21107h.42826273.0.0", extra_headers=SELLER_HEADERS)
    if res2.get("ok"):
        detail = (res2.get("data") or {}).get("data") or {}
        if isinstance(detail, dict) and _t(detail.get("itemId")):
            return {"ok": True, "detail": detail, "form": map_detail(detail),
                    "kind": "seller", "cookie_str": res2.get("cookie_str", cookie_str)}
    err = res2.get("error") or personal_err or "平台未返回商品详情"
    if "UNAUTHORIZED" in err or "无权限访问" in err or "COMMONPRO" in err:
        err = "该账号未开通鱼小铺，且个人号商品详情接口不可用；请到闲鱼 APP 修改后重新同步"
    return {"ok": False, "error": err, "kind": "",
            "cookie_str": res2.get("cookie_str") or res.get("cookie_str") or cookie_str}


def _image_entries(detail: dict, urls: list) -> list:
    """按目标 URL 列表重建图片条目：平台已有图原样复用，新图用默认尺寸。

    视频条目（type != 0）永远原样保留，避免全量覆盖把视频弄丢。
    """
    old = detail.get("imageInfoDOList") or []
    by_url = {}
    for e in old:
        if isinstance(e, dict) and _t(e.get("url")) and _i(e.get("type")) == 0:
            by_url.setdefault(_t(e["url"]), e)
    entries = []
    for idx, url in enumerate(urls[:9], 1):
        url = _t(url)
        if not url:
            continue
        e = dict(by_url[url]) if url in by_url else {
            "url": url, "type": "0", "widthSize": "800", "heightSize": "800",
            "major": "false", "templateIndex": "0", "status": "done",
            "extraInfo": {"raw": "false", "isT": "false", "isH": "false"},
        }
        # GH：edit 请求用原生布尔/整数，只有第一张 major=true
        e["major"] = idx == 1
        e["widthSize"] = _i(e.get("widthSize"), 800)
        e["heightSize"] = _i(e.get("heightSize"), 800)
        e["type"] = _i(e.get("type"))
        entries.append(e)
    # 视频原样回传（不参与 major 排序）
    entries.extend(dict(e) for e in old
                   if isinstance(e, dict) and _t(e.get("url")) and _i(e.get("type")) != 0)
    return entries


def _build_payload(detail: dict, changes: dict, item_id: str, account_tail: str = "0000") -> dict:
    """以平台快照为底，只覆盖用户改动的字段（GH 全量覆盖 + 快照复用）。"""
    # 从完整快照起步：未改动的字段一律原样回传，避免丢类目/属性/地址/协议
    payload = {k: v for k, v in detail.items()
               if k not in ("redirectUrl", "jumpUrl", "categoryBarDTO")}
    payload["itemId"] = item_id

    if "title" in changes or "description" in changes:
        text = dict(detail.get("itemTextDTO") or {})
        if "title" in changes:
            text["title"] = _t(changes["title"])
        if "description" in changes:
            text["desc"] = _t(changes["description"])
        text["titleDescSeparate"] = True
        payload["itemTextDTO"] = text

    if "price" in changes or "original_price" in changes:
        price = dict(detail.get("itemPriceDTO") or {})
        if "price" in changes:
            price["priceInCent"] = _cent(changes["price"])
        if "original_price" in changes:
            price["origPriceInCent"] = _cent(changes["original_price"] or changes.get("price") or 0)
        payload["itemPriceDTO"] = price

    if "images" in changes:
        payload["imageInfoDOList"] = _image_entries(detail, changes["images"] or [])

    if "quantity" in changes:
        payload["quantity"] = str(max(0, _i(changes["quantity"])))

    if "shipping_method" in changes or "postage" in changes or "support_pickup" in changes:
        fee = dict(detail.get("itemPostFeeDTO") or {})
        method = _t(changes.get("shipping_method")) or shipping_method_from_post_fee(fee)
        if method == "free":
            fee.update({"canFreeShipping": "true", "supportFreight": "true", "templateId": "0"})
        elif method == "none":
            fee.update({"canFreeShipping": "false", "supportFreight": "false"})
        elif method in ("fixed", "distance", "template"):
            fee.update({"canFreeShipping": "false", "supportFreight": "true",
                        "templateId": "-100" if method in ("distance", "template") else "0"})
        if "postage" in changes:
            fee["postPriceInCent"] = _cent(changes["postage"])
        if "support_pickup" in changes:
            fee["onlyTakeSelf"] = "true" if changes["support_pickup"] else "false"
        payload["itemPostFeeDTO"] = fee

    payload["uniqueCode"] = f"{int(time.time() * 1000)}{account_tail}"
    payload["sourceId"] = "pcMainPublish"
    payload["bizcode"] = "pcMainPublish"
    payload["publishScene"] = "pcMainPublish"
    return payload


def prepare_images(changes: dict, cookie_str: str, account_id: int = 0) -> tuple[dict, str, str]:
    """把 changes['images'] 里的本地 /static/... 图片先上传到闲鱼 CDN。

    GH 的 build_item_payload(static_root=...) 就是干这件事：商品图必须是
    img.alicdn.com 的可访问 URL，直接把本地相对路径写回平台会变成裂图。
    已是 http(s) CDN 地址的图（平台原有图）原样保留，避免重复上传。

    返回 (changes副本, cookie_str, error)。
    """
    if "images" not in changes:
        return dict(changes), cookie_str, ""
    from xianyu_api import ensure_cdn_image
    out = dict(changes)
    urls, errs = [], []
    cur = cookie_str
    for src in (changes.get("images") or []):
        src = _t(src)
        if not src:
            continue
        if src.startswith(("http://", "https://")):
            urls.append(src)
            continue
        r = ensure_cdn_image(account_id, cur, src)
        if r.get("cookie_str"):
            cur = r["cookie_str"]
        if r.get("ok"):
            urls.append(r["url"])
        else:
            errs.append(f"{src[-24:]}：{r.get('error', '上传失败')}")
    if errs:
        return dict(changes), cur, "图片上传到闲鱼失败：" + "；".join(errs)[:200]
    out["images"] = urls
    return out, cur, ""


def submit_edit(cookie_str: str, item_id: str, changes: dict,
                kind: str = "personal", account_id: int = 0) -> dict:
    """提交平台商品编辑。

    GH 的关键安全步骤：提交前**重新拉取平台详情作为快照**，
    避免用过期数据覆盖平台最新状态；成功后由调用方重新同步商品。
    """
    # 先把本地新图转存到闲鱼 CDN（GH build_item_payload static_root 逻辑）
    changes, cookie_str, img_err = prepare_images(changes, cookie_str, account_id)
    if img_err:
        return {"ok": False, "error": img_err, "cookie_str": cookie_str}
    snap = fetch_detail(cookie_str, item_id)
    if not snap.get("ok"):
        return {"ok": False, "error": snap.get("error", "拉取平台详情失败"),
                "cookie_str": snap.get("cookie_str", cookie_str)}
    detail = snap["detail"]
    current = snap["form"]
    kind = snap.get("kind") or kind
    cookie_str = snap.get("cookie_str", cookie_str)

    # 硬守卫：个人号 edit 是「全量覆盖」，即使用户只改标题，平台也会把
    # 售罄商品（quantity=0）强制补成库存 1、itemStatus 置 0（实测无法用接口撤回）。
    # 因此售罄商品一律禁止写回，避免再次把售罄商品意外放量。要改请到闲鱼 APP。
    if kind != "seller" and _i(detail.get("quantity")) == 0:
        return {"ok": False, "cookie_str": cookie_str,
                "error": "该商品在闲鱼上是「售罄」状态。个人号网页编辑接口会把售罄商品强制改成在售且无法撤回，"
                         "已禁止写回保护你的商品。请到闲鱼 APP 修改标题/详情/价格，再回本系统点「重新同步」。"}

    # 只提交真正改动的字段，避免无意义的全量覆盖（个人号 edit 会补库存）
    diff = {}
    for key in ("title", "description", "price", "original_price", "quantity",
                "shipping_method", "postage", "support_pickup"):
        if key not in changes:
            continue
        new, old = changes[key], current.get(key)
        if key == "price" or key == "original_price" or key == "postage":
            try:
                same = abs(float(new or 0) - float(old or 0)) < 0.005
            except (TypeError, ValueError):
                same = False
        elif key == "quantity":
            same = _i(new) == _i(old)
        elif key == "support_pickup":
            same = bool(new) == bool(old)
        else:
            same = _t(new) == _t(old)
        if not same:
            diff[key] = new
    if "images" in changes and [ _t(x) for x in (changes["images"] or []) ] != current.get("images"):
        diff["images"] = changes["images"]
    if not diff:
        return {"ok": True, "no_change": True, "changed": [], "msg": "与平台当前信息一致，未提交",
                "cookie_str": cookie_str}

    payload = _build_payload(detail, diff, item_id, str(account_id)[-4:].rjust(4, "0"))
    if kind == "seller":
        res = mtop_call(cookie_str, SELLER_EDIT_API,
                        {"inputJson": json.dumps(payload, ensure_ascii=False, separators=(",", ":"))},
                        origin=SELLER_ORIGIN, referer=SELLER_REFERER,
                        spm="a21107h.42826273.0.0", extra_headers=SELLER_HEADERS)
    else:
        # 个人号：载荷直接作为 data（实测 inputJson 包裹会报「发布失败」）
        res = mtop_call(cookie_str, PERSONAL_EDIT_API, payload,
                        origin=WWW_ORIGIN, referer=PUBLISH_REFERER,
                        spm="a21ybx.publish.0.0")
    cookie_str = res.get("cookie_str", cookie_str)
    if not res.get("ok"):
        return {"ok": False, "error": res.get("error", "平台编辑失败"),
                "kind": res.get("kind"), "cookie_str": cookie_str}
    # 平台可能 ret 成功但业务体里返回失败标志（GH 也做了这层判断）
    j = res.get("data") or {}
    data = j.get("data") if isinstance(j.get("data"), dict) else {}
    for key in ("success", "isSuccess"):
        if key in data and data.get(key) in (False, "false", "False"):
            return {"ok": False, "error": _t(data.get("msg") or data.get("message")) or "平台返回编辑失败",
                    "cookie_str": cookie_str}
    labels = {
        "title": "标题", "description": "详情", "price": "价格", "original_price": "原价",
        "images": "图片", "quantity": "库存", "shipping_method": "发货方式",
        "postage": "运费", "support_pickup": "支持自提",
    }
    return {"ok": True, "changed": [labels.get(k, k) for k in diff],
            "msg": "已提交到闲鱼平台：" + "、".join(labels.get(k, k) for k in diff),
            "cookie_str": cookie_str, "kind": kind}
