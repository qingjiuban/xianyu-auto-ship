# -*- coding: utf-8 -*-
"""
闲鱼开放接口封装（学习自 zhinianboke/xianyu-auto-reply 优秀项目）
- mtop 签名：MD5(token&t&appKey&data)
- 商品列表：mtop.idle.web.xyh.item.list（个人版）/ mtop.alibaba.idle.seller.pc.common.item.search（鱼小铺）
- 订单列表：mtop.taobao.idle.trade.merchant.sold.get（返回 data.module.items）
- 待评价列表：mtop.taobao.idle.merchant.rate.list
只抓「在售」商品（itemStatus=0），下架的自然不返回。

权限差异（实测，别再搞混）：
- 鱼小铺**商品搜索**接口要带 idle_site_biz_code=COMMONPRO / needLoginPC；
- **订单 / 评价**接口绝不能带这两个头，否则普通个人号一律
  PERMISSION_EXCEPTION::无权限访问。GH order_service / rate_service 原版也没带。
"""
import json
import os
import time
import hashlib
import threading
import requests

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36")
APP_KEY = "34839810"
H5_BASE = "https://h5api.m.goofish.com/h5"
TIMEOUT = 20


def parse_cookie(cookie_str: str) -> dict:
    """把 Cookie 字符串转 dict"""
    out = {}
    for part in (cookie_str or "").replace("\n", "").replace("\r", "").split(";"):
        if "=" in part:
            k, v = part.split("=", 1)
            k, v = k.strip(), v.strip()
            if k:
                out[k] = v
    return out


def generate_sign(t: str, token: str, data: str, app_key: str = APP_KEY) -> str:
    msg = f"{token}&{t}&{app_key}&{data}"
    return hashlib.md5(msg.encode("utf-8")).hexdigest()


TOKEN_EXPIRED_MARKERS = ("FAIL_SYS_TOKEN_EXOIRED", "FAIL_SYS_TOKEN_EXPIRED",
                         "FAIL_SYS_TOKEN_EMPTY", "令牌过期", "令牌为空")


def _set_cookies(resp) -> dict:
    """逐条读取 Set-Cookie。

    requests 的 headers.get('Set-Cookie') 会把多条拼成一行，Expires 里的逗号
    会把 Cookie 切碎；必须走 raw.headers.getlist。
    """
    out = {}
    try:
        lines = resp.raw.headers.getlist("Set-Cookie")
    except Exception:
        lines = []
    if not lines:
        lines = [x for x in (resp.headers.get("Set-Cookie") or "").split(", ") if "=" in x]
    for line in lines:
        head = (line or "").split(";")[0]
        if "=" not in head:
            continue
        k, v = head.split("=", 1)
        if k.strip():
            out[k.strip()] = v.strip()
    return out


def mtop_call(cookie_str: str, api: str, data: dict, *,
              version: str = "1.0", origin: str = "https://www.goofish.com",
              referer: str = "https://www.goofish.com/",
              spm: str = "a21ybx.item.0.0", extra_headers: dict = None,
              resp_type: str = "originaljson", value_type: str = "",
              extra_params: dict = None) -> dict:
    """通用 mtop 调用，返回 {ok, data, error, cookies, cookie_str, kind}

    令牌过期时用响应里的新 `_m_h5_tk` 重签重试（最多 3 次），
    并把刷新后的 Cookie 一起返回，调用方负责写库。

    resp_type / value_type 用于对齐平台不同接口的要求：卖家订单列表要
    originaljson + valueType=string，待评价列表要 json，普通接口默认
    originaljson。注意：**只有鱼小铺商品搜索接口**才需要
    idle_site_biz_code=COMMONPRO 头，订单/评价接口带这个头会被判为
    「非本人权限」并返回 PERMISSION_EXCEPTION::无权限访问（实测）。
    """
    cur = cookie_str or ""
    new_cookies = {}
    last_error = ""
    for _ in range(3):
        cookies = parse_cookie(cur)
        if not cookies:
            return {"ok": False, "error": "Cookie 为空", "kind": "invalid", "cookie_str": cur}
        token = (cookies.get("_m_h5_tk", "") or "").split("_")[0]
        t = str(int(time.time() * 1000))
        data_val = json.dumps(data, separators=(",", ":"), ensure_ascii=False)
        params = {
            "jsv": "2.7.2", "appKey": APP_KEY, "t": t,
            "sign": generate_sign(t, token, data_val), "v": version,
            "type": resp_type, "accountSite": "xianyu", "dataType": "json",
            "timeout": "20000", "api": api, "sessionOption": "AutoLoginOnly",
            "spm_cnt": spm,
        }
        if value_type:
            params["valueType"] = value_type
        if extra_params:
            params.update(extra_params)
        headers = {
            "Accept": "application/json",
            "Content-Type": "application/x-www-form-urlencoded",
            "Origin": origin, "Referer": referer,
            "User-Agent": UA, "Cookie": cur,
        }
        if extra_headers:
            headers.update(extra_headers)
        try:
            r = requests.post(f"{H5_BASE}/{api}/{version}/", params=params,
                              data={"data": data_val}, headers=headers, timeout=TIMEOUT)
            j = r.json()
        except Exception as e:
            return {"ok": False, "error": str(e)[:200], "kind": "network",
                    "cookie_str": cur, "cookies": new_cookies}
        new = _set_cookies(r)
        new_cookies.update(new)
        cur = merge_cookie(cur, new)
        ret = j.get("ret") if isinstance(j, dict) else []
        if isinstance(ret, str):
            ret = [ret]
        ret_str = " ".join(str(x) for x in (ret or []))
        if "SUCCESS" in ret_str:
            return {"ok": True, "data": j, "cookies": new_cookies,
                    "cookie_str": cur, "kind": "ok"}
        last_error = ret_str or "接口返回异常"
        if not any(m in ret_str for m in TOKEN_EXPIRED_MARKERS):
            if any(m in ret_str for m in ("PERMISSION_EXCEPTION", "无权限访问", "UNAUTHORIZED")):
                kind = "permission"
            elif "SESSION_EXPIRED" in ret_str or "SESSION_EXOIRED" in ret_str:
                kind = "session"
            elif any(m in ret_str for m in ("USER_VALIDATE", "RGV587", "被挤爆")):
                kind = "risk"
            else:
                kind = "fail"
            return {"ok": False, "data": j, "error": last_error, "kind": kind,
                    "cookies": new_cookies, "cookie_str": cur}
        time.sleep(0.3)
    return {"ok": False, "error": last_error, "kind": "token",
            "cookies": new_cookies, "cookie_str": cur}


def merge_cookie(cookie_str: str, new: dict) -> str:
    c = parse_cookie(cookie_str)
    c.update(new or {})
    return "; ".join(f"{k}={v}" for k, v in c.items())


def _check_ret(j: dict) -> tuple[bool, str]:
    ret = j.get("ret", []) if isinstance(j, dict) else []
    if isinstance(ret, str):
        ret = [ret]
    ret_str = " ".join(str(x) for x in ret)
    if "SUCCESS" in ret_str:
        return True, ""
    return False, ret_str or "接口返回异常"


def _pick_image(pic) -> str:
    """从 picInfo 里取图片地址（结构多变，做递归兜底）"""
    if isinstance(pic, str):
        return pic
    if isinstance(pic, dict):
        for key in ("url", "picUrl", "imageUrl", "itemImageUrl"):
            v = pic.get(key)
            if isinstance(v, str) and v.startswith("http"):
                return v
        pics = pic.get("pics")
        if isinstance(pics, list) and pics:
            u = _pick_image(pics[0])
            if u:
                return u
        for v in pic.values():
            u = _pick_image(v)
            if u:
                return u
    if isinstance(pic, list):
        for v in pic:
            u = _pick_image(v)
            if u:
                return u
    return ""


def _friendly_fetch_error(err: str) -> str:
    """把闲鱼原始错误翻译成用户能看懂的话"""
    e = err or ""
    if "PERMISSION_EXCEPTION" in e:
        return "接口请求头与账号权限不匹配（订单/评价接口不能带鱼小铺商家标识）"
    if "UNAUTHORIZED" in e or "无权限访问" in e:
        return "账号未开通鱼小铺或登录态异常"
    if "SESSION_EXPIRED" in e or "SESSION_EXOIRED" in e or "Session过期" in e:
        return "登录态已失效，请重新扫码登录"
    if "RGV587" in e or "被挤爆" in e or "USER_VALIDATE" in e:
        return "触发闲鱼风控，请稍后再试"
    if "TOKEN" in e or "令牌" in e:
        return "登录令牌刷新失败，请重试或重新扫码"
    return e[:80] or "未知错误"


def fetch_items(cookie_str: str, page: int = 1, page_size: int = 20,
                source: str = "auto") -> dict:
    """拉取「在售」商品列表。
    source: auto=自动判断 / personal=个人版 / seller=鱼小铺
    返回 {ok, items, has_more, total_fetched, error, cookie_str}
    items: [{item_id, title, price, image, status, source, skus}]

    学习自 GH 实测：个人版接口 mtop.idle.web.xyh.item.list 不能带 groupId
    （硬编码的 58877261 只对部分账号有效，带错分组会返回空列表）；
    鱼小铺接口未开通时返回 FAIL_BIZ_IDLE_USER_UNAUTHORIZED::无权限访问，
    这只是「不是鱼小铺账号」，不是错误。
    """
    sources = [source] if source in ("personal", "seller") else ["personal", "seller"]
    personal_res = None
    last_err = ""
    for src in sources:
        if src == "personal":
            data = {
                "needGroupInfo": False, "pageNumber": page, "pageSize": page_size,
                "userId": parse_cookie(cookie_str).get("unb", ""),
            }
            res = mtop_call(cookie_str, "mtop.idle.web.xyh.item.list", data,
                            spm="a21ybx.item.0.0")
        else:
            data = {
                "pageNo": page, "pageSize": page_size, "bizType": "commonPro",
                "searchRequest": "{}", "itemStatus": "0",  # 0=在售
            }
            res = mtop_call(cookie_str, "mtop.alibaba.idle.seller.pc.common.item.search", data,
                            origin="https://seller.goofish.com",
                            referer="https://seller.goofish.com/?site=COMMONPRO",
                            spm="a21107h.42826273.0.0",
                            extra_headers={"idle_site_biz_code": "COMMONPRO",
                                           "idle_user_group_member_id": "",
                                           "needLoginPC": "true"})
        if not res.get("ok"):
            last_err = res.get("error", "请求失败")
            if src == "personal":
                personal_res = res
                if source == "auto":
                    continue  # 个人版失败，再试鱼小铺
            # 鱼小铺「无权限访问」= 未开通鱼小铺：个人版已成功过则以个人版为准；
            # 个人版也失败时报个人版的真实错误（如登录态失效）
            if src == "seller" and ("UNAUTHORIZED" in last_err or "无权限访问" in last_err):
                if personal_res is not None:
                    break
                return {"ok": False, "error": "该账号未开通鱼小铺", "kind": "not_seller",
                        "items": [], "has_more": False}
            if src == "seller" and personal_res is not None and personal_res.get("ok"):
                break  # 个人版已成功（0 件在售），忽略鱼小铺其它错误
            continue
        j = res.get("data", {})
        ok, err = _check_ret(j)
        if not ok:
            last_err = err
            if src == "personal":
                personal_res = res
                if source == "auto":
                    continue
            if src == "seller" and ("UNAUTHORIZED" in err or "无权限访问" in err):
                if personal_res is not None:
                    break
                return {"ok": False, "error": "该账号未开通鱼小铺", "kind": "not_seller",
                        "items": [], "has_more": False}
            if src == "seller" and personal_res is not None and personal_res.get("ok"):
                break
            continue

        items, has_more = [], False
        if src == "personal":
            # 真实结构：data.cardList[].cardData{id,title,priceInfo.price,picInfo}
            d = j.get("data") or {}
            raw_list = []
            for card in (d.get("cardList") or []):
                if isinstance(card, dict) and isinstance(card.get("cardData"), dict):
                    raw_list.append(card["cardData"])
            if not raw_list:
                raw_list = (d.get("itemList") or d.get("itemVoList") or
                            d.get("list") or d.get("resultList") or [])
            # 个人版用 nextPage 字段判断是否还有下一页
            has_more = bool(d.get("nextPage")) or len(raw_list) >= page_size
        else:
            biz = (((j.get("res") or {}).get("data") or {}).get("data") or {})
            raw_list = biz.get("itemSearchResponseList") or []
            has_more = bool(biz.get("hasNextPage"))

        for raw in raw_list or []:
            if not isinstance(raw, dict):
                continue
            item_id = str(raw.get("id") or raw.get("itemId") or "")
            if not item_id:
                continue
            pic = (raw.get("picInfo") or raw.get("pic_info") or
                   raw.get("imageUrl") or raw.get("itemImageUrl") or "")
            price = raw.get("price")
            if not price and isinstance(raw.get("priceInfo"), dict):
                price = raw["priceInfo"].get("price")
            price = price or raw.get("reservePrice") or raw.get("priceText") or ""
            items.append({
                "item_id": item_id,
                "title": raw.get("title") or raw.get("itemTitle") or "",
                "price": str(price),
                "image": _pick_image(pic),
                "status": "onsale",  # 只抓在售
                "source": src,
                "skus": raw.get("idleItemSkuList") or [],
            })
        # auto 模式下：个人版成功但 0 件，可能是鱼小铺账号，再试鱼小铺；
        # 鱼小铺返回「无权限访问」会在上面的循环里回落为个人版结果
        if not items and src == "personal" and source == "auto":
            personal_res = {"ok": True, "data": j, "cookies": res.get("cookies", {}),
                            "cookie_str": res.get("cookie_str", cookie_str)}
            continue
        return {"ok": True, "items": items, "has_more": has_more,
                "source": src, "cookie_str": res.get("cookie_str", cookie_str),
                "new_cookies": res.get("cookies", {})}
    # 循环结束：个人版成功（0 件）且鱼小铺不可用 → 返回个人版的空结果
    if personal_res is not None and personal_res.get("ok"):
        return {"ok": True, "items": [], "has_more": False, "source": "personal",
                "cookie_str": personal_res.get("cookie_str", cookie_str),
                "new_cookies": personal_res.get("cookies", {}),
                "msg": "该账号暂无在售商品"}
    return {"ok": False, "error": _friendly_fetch_error(last_err),
            "raw_error": last_err, "items": [], "has_more": False}


def fetch_all_items(cookie_str: str, max_pages: int = 10,
                    page_size: int = 20) -> dict:
    """翻页拉取全部在售商品"""
    all_items, seen = [], set()
    cur_cookie = cookie_str
    for page in range(1, max_pages + 1):
        res = fetch_items(cur_cookie, page=page, page_size=page_size)
        if not res.get("ok"):
            if page == 1:
                return res  # 第一页就失败，直接返回错误
            break
        cur_cookie = res.get("cookie_str", cur_cookie)
        fresh = 0
        for it in res["items"]:
            if it["item_id"] not in seen:
                seen.add(it["item_id"])
                all_items.append(it)
                fresh += 1
        if not res.get("has_more") or fresh == 0:
            break
    return {"ok": True, "items": all_items, "total": len(all_items),
            "cookie_str": cur_cookie}


# ============================================================
# 平台侧发货 / 评价 / 订单（学习自 zhinianboke/xianyu-auto-reply）
# ============================================================

def confirm_ship(cookie_str: str, order_id: str, trade_text: str = "") -> dict:
    """点闲鱼「已发货」（无需物流）。

    接口：mtop.taobao.idle.logistic.consign.dummy
    - trade_text 非空时走「无需邮寄表单」：买家能看到一段发货凭证文字
    - 已发货过的订单返回 ORDER_ALREADY_DELIVERY，视为成功
    返回 {ok, msg, error, already}
    """
    if not order_id:
        return {"ok": False, "error": "缺少订单号"}
    data = {
        "orderId": str(order_id),
        "tradeText": (trade_text or "").strip(),
        "picList": [],
        "newUnconsign": True,
    }
    res = mtop_call(cookie_str, "mtop.taobao.idle.logistic.consign.dummy", data,
                    version="1.0", origin="https://www.goofish.com",
                    referer="https://www.goofish.com/",
                    spm="a21ybx.item.0.0")
    if not res.get("ok"):
        return {"ok": False, "error": res.get("error", "请求失败"),
                "cookie_str": cookie_str}
    j = res.get("data") or {}
    ret = j.get("ret", []) or []
    ret_str = " ".join(str(x) for x in ret) if isinstance(ret, list) else str(ret)
    cookie_out = res.get("cookie_str", cookie_str)
    if "ORDER_ALREADY_DELIVERY" in ret_str or "已发货" in ret_str:
        return {"ok": True, "already": True, "msg": "订单此前已发货",
                "cookie_str": cookie_out}
    if "SUCCESS" in ret_str:
        return {"ok": True, "already": False, "msg": "已确认发货",
                "cookie_str": cookie_out}
    return {"ok": False, "error": ret_str or "确认发货失败",
            "cookie_str": cookie_out}


def rate_buyer(cookie_str: str, trade_id: str, feedback: str = "不错的买家") -> dict:
    """评价买家（默认好评）。

    接口：mtop.taobao.idle.rate.create v4.0
    返回 {ok, msg, error}
    """
    if not trade_id:
        return {"ok": False, "error": "缺少订单号"}
    data = {
        "tradeId": str(trade_id),
        "rate": 1,                      # 1 = 好评
        "feedback": (feedback or "不错的买家")[:200],
        "createOrAppend": 0,
    }
    res = mtop_call(cookie_str, "mtop.taobao.idle.rate.create", data,
                    version="4.0", origin="https://www.goofish.com",
                    referer="https://www.goofish.com/",
                    spm="a21ybx.item.0.0")
    if not res.get("ok"):
        return {"ok": False, "error": res.get("error", "请求失败"),
                "cookie_str": cookie_str}
    j = res.get("data") or {}
    ok, err = _check_ret(j)
    if ok:
        return {"ok": True, "msg": "已评价", "cookie_str": res.get("cookie_str", cookie_str)}
    return {"ok": False, "error": err, "cookie_str": res.get("cookie_str", cookie_str)}


def _module_of(j: dict) -> dict:
    """卖家类接口统一返回 data.module.items，不是 data.orderList / data.list。"""
    if not isinstance(j, dict):
        return {}
    return (j.get("data") or {}).get("module") or {}


def _has_next(module: dict) -> bool:
    """nextPage 在不同接口里可能是 bool / 'true' / 'false' / 数字，统一判断。"""
    v = module.get("nextPage")
    if isinstance(v, bool):
        return v
    if isinstance(v, (int, float)):
        return bool(v)
    return str(v or "").strip().lower() in ("true", "1", "yes")


def _seller_error(res: dict, cookie_str: str) -> dict:
    """卖家接口失败的统一返回：保留原始错误便于排查，同时给人能看懂的提示。"""
    raw = res.get("error", "请求失败") or "请求失败"
    return {"ok": False, "error": _friendly_fetch_error(raw), "raw_error": raw,
            "kind": res.get("kind", "fail"), "items": [],
            "cookie_str": res.get("cookie_str", cookie_str)}


def fetch_pending_rates(cookie_str: str, page: int = 1, page_size: int = 20) -> dict:
    """拉取「待卖家评价」的订单列表。

    接口：mtop.taobao.idle.merchant.rate.list v1.0（type=json）
    sellerRateStatus=5 表示待评价；返回结构 data.module.items[]，
    字段在 merchantCommonData / merchantBuyerVO / merchantItemVO 里。

    **权限要点（实测）**：不能带 idle_site_biz_code=COMMONPRO 头，否则普通个人号
    一律返回 PERMISSION_EXCEPTION::无权限访问。GH rate_service 原版也没带这个头，
    只有鱼小铺「商品搜索」接口才需要它。
    """
    data = {
        "pageNumber": page,
        "rowsPerPage": page_size,
        "queryType": "ORDER",
        "rateSearchParam": {"sellerRateStatus": "5"},
    }
    res = mtop_call(cookie_str, "mtop.taobao.idle.merchant.rate.list", data,
                    version="1.0", origin="https://seller.goofish.com",
                    referer="https://seller.goofish.com/?site=COMMONPRO",
                    spm="a21107h.42826273.0.0",
                    resp_type="json", value_type="string")
    if not res.get("ok"):
        return _seller_error(res, cookie_str)
    module = _module_of(res.get("data") or {})
    items = []
    for it in module.get("items") or []:
        if not isinstance(it, dict):
            continue
        cd = it.get("merchantCommonData") or it.get("commonData") or {}
        buyer = it.get("merchantBuyerVO") or it.get("buyerInfoVO") or {}
        iv = it.get("merchantItemVO") or it.get("itemVO") or {}
        trade_id = str(cd.get("orderId") or cd.get("tradeId") or it.get("tradeId") or "")
        if not trade_id:
            continue
        items.append({
            "trade_id": trade_id,
            "item_id": str(cd.get("itemId") or ""),
            "buyer_id": str(buyer.get("buyerId") or ""),
            "buyer_nick": str(buyer.get("userNick") or ""),
            "title": str(iv.get("title") or it.get("title") or ""),
            "amount": str(it.get("amount") or ""),
            "created": str(cd.get("createTime") or ""),
        })
    try:
        total = int(module.get("totalCount") or len(items))
    except (TypeError, ValueError):
        total = len(items)
    return {"ok": True, "items": items,
            "total": total, "has_more": _has_next(module),
            "cookie_str": res.get("cookie_str", cookie_str)}


def fetch_sold_orders(cookie_str: str, page: int = 1, page_size: int = 20,
                      query_code: str = "ALL") -> dict:
    """拉取我卖出的订单。

    接口：mtop.taobao.idle.trade.merchant.sold.get v1.0
    query_code: ALL=全部 / NOT_SHIP=待发货
    返回 {ok, items:[{order_no, trade_id, item_id, buyer_id, buyer_nick, title, price, status, created}], error}

    **权限要点（实测）**：GH order_service 原版用 originaljson + valueType=string，
    且不带 idle_site_biz_code 头。给订单接口带上鱼小铺商家标识后，普通个人号
    一律返回 PERMISSION_EXCEPTION::无权限访问——这就是「同步都没权限」的根因。
    返回结构是 data.module.items[]，字段分散在 commonData / buyerInfoVO /
    priceVO / itemVO 里，不是扁平的 orderList。
    """
    data = {
        "pageNumber": page,
        "rowsPerPage": page_size,
        "orderIds": "",
        "queryCode": query_code,
        "orderSearchParam": "{}",
    }
    res = mtop_call(cookie_str, "mtop.taobao.idle.trade.merchant.sold.get", data,
                    version="1.0", origin="https://seller.goofish.com",
                    referer="https://seller.goofish.com/",
                    spm="a21107h.42826273.0.0",
                    resp_type="originaljson", value_type="string")
    if not res.get("ok"):
        return _seller_error(res, cookie_str)
    module = _module_of(res.get("data") or {})
    items = []
    for it in module.get("items") or []:
        if not isinstance(it, dict):
            continue
        cd = it.get("commonData") or it.get("merchantCommonData") or {}
        buyer = it.get("buyerInfoVO") or it.get("merchantBuyerVO") or {}
        price = it.get("priceVO") or {}
        iv = it.get("itemVO") or it.get("merchantItemVO") or {}
        order_no = str(cd.get("orderId") or cd.get("tradeId") or
                       it.get("orderId") or it.get("bizOrderId") or "")
        if not order_no:
            continue
        status = str(cd.get("orderStatus") or it.get("orderStatus") or "")
        if not status:
            # 兜底：从「发货/退款状态」列里取中文状态
            for col in it.get("columnVOList") or []:
                if not isinstance(col, dict):
                    continue
                for cv in col.get("contentVOList") or []:
                    if isinstance(cv, dict):
                        txt = str((cv.get("key") or {}).get("text") or cv.get("text") or "")
                        if txt:
                            status = txt
                            break
                if status:
                    break
        # 买家拍下的件数：GH order_service 从 priceVO.buyNum 解析，多数量发货据此取 N 张卡券。
        # 兜底也看 commonData / itemVO 上的 buyNum / quantity / buyAmount，拿不到按 1 件。
        qty_raw = (price.get("buyNum") or cd.get("buyNum") or iv.get("buyNum") or
                   cd.get("quantity") or it.get("buyNum") or "1")
        try:
            quantity = max(1, int(str(qty_raw).strip()))
        except Exception:
            quantity = 1
        items.append({
            "order_no": order_no,
            "trade_id": order_no,
            "item_id": str(cd.get("itemId") or ""),
            "buyer_id": str(buyer.get("buyerId") or ""),
            "buyer_nick": str(buyer.get("userNick") or it.get("buyerNick") or ""),
            "title": str(iv.get("title") or it.get("itemTitle") or ""),
            "price": str(price.get("totalPrice") or price.get("auctionPrice") or
                         it.get("price") or ""),
            "quantity": quantity,
            "status": status,
            "created": str(cd.get("createTime") or cd.get("paySuccessTime") or ""),
            "is_rated": str(cd.get("sellerRateStatus") or "") == "4",
        })
    return {"ok": True, "items": items,
            "has_more": _has_next(module),
            "total": len(items),
            "cookie_str": res.get("cookie_str", cookie_str)}


UPLOAD_URL = ("https://stream-upload.goofish.com/api/upload.api"
              "?floderId=0&appkey=xy_chat&_input_charset=utf-8")

# 已上传过的图片缓存：(account_id, 原始地址) -> 闲鱼 CDN 地址
_CDN_CACHE = {}
_CDN_LOCK = threading.Lock()


def load_image_bytes(src: str):
    """把卡券里的图片地址读成 bytes。

    支持两种来源：
      - /static/uploads/xxx.jpg —— 本系统上传的本地文件
      - http(s)://...            —— 外链图片，直接下载
    返回 (data, error)
    """
    if not src:
        return None, "图片地址为空"
    try:
        if src.startswith("/static/"):
            path = os.path.join(os.path.dirname(os.path.abspath(__file__)), src.lstrip("/"))
            if not os.path.exists(path):
                return None, "本地图片不存在（可能已被清理）"
            with open(path, "rb") as f:
                return f.read(), ""
        if src.startswith(("http://", "https://")):
            r = requests.get(src, timeout=TIMEOUT, headers={"User-Agent": UA})
            if r.status_code != 200 or not r.content:
                return None, f"下载图片失败 HTTP {r.status_code}"
            if len(r.content) > 8 * 1024 * 1024:
                return None, "图片超过 8MB"
            return r.content, ""
        return None, f"不支持的图片地址：{src[:40]}"
    except Exception as e:
        return None, f"读取图片失败：{e}"


def upload_to_cdn(cookie_str: str, data: bytes, filename: str = "img.jpg") -> dict:
    """把图片上传到闲鱼 CDN，返回 {ok, url, error, cookie_str}。

    闲鱼聊天发图不会替你转存外部链接，必须先过 stream-upload 拿到 CDN 地址，
    否则买家那边只会看到一张裂图。
    """
    try:
        headers = {
            "cookie": cookie_str or "",
            "Referer": "https://www.goofish.com/",
            "User-Agent": UA,
            "x-requested-with": "XMLHttpRequest",
            "Accept": "application/json, text/javascript, */*; q=0.01",
        }
        r = requests.post(UPLOAD_URL, headers=headers,
                          files={"file": (filename, data, "image/jpeg")}, timeout=40)
        if r.status_code != 200:
            return {"ok": False, "error": f"上传失败 HTTP {r.status_code}"}
        txt = r.text or ""
        if "<!DOCTYPE html>" in txt or "<html>" in txt:
            return {"ok": False, "error": "Cookie 已失效，无法上传图片"}
        j = r.json()
        url = ""
        if isinstance(j, dict):
            d = j.get("data") if isinstance(j.get("data"), dict) else {}
            o = j.get("object") if isinstance(j.get("object"), dict) else {}
            res = j.get("result") if isinstance(j.get("result"), dict) else {}
            url = (d.get("url") or d.get("fileUrl") or d.get("file_url")
                   or o.get("url") or res.get("url") or j.get("url") or "")
        if not url:
            return {"ok": False, "error": f"上传响应异常：{txt[:120]}"}
        return {"ok": True, "url": url}
    except Exception as e:
        return {"ok": False, "error": f"上传异常：{e}"}


def ensure_cdn_image(account_id: int, cookie_str: str, src: str) -> dict:
    """确保图片在闲鱼 CDN 上，同一账号同一张图只传一次。"""
    key = (int(account_id or 0), src)
    with _CDN_LOCK:
        hit = _CDN_CACHE.get(key)
    if hit:
        return {"ok": True, "url": hit, "cached": True}
    data, err = load_image_bytes(src)
    if err:
        return {"ok": False, "error": err}
    r = upload_to_cdn(cookie_str, data, f"card_{int(time.time())}.jpg")
    if r.get("ok"):
        with _CDN_LOCK:
            if len(_CDN_CACHE) > 500:
                _CDN_CACHE.clear()
            _CDN_CACHE[key] = r["url"]
    return r


if __name__ == "__main__":
    import sys
    print(fetch_all_items(sys.argv[1]) if len(sys.argv) > 1 else "usage: cookie")
