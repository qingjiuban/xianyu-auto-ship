// 闲鱼自动发货系统 · 前端逻辑
const API = '';
let currentPage = 'dashboard';
let cache = {};

// ---------- 工具 ----------
async function api(path, opts = {}) {
  const r = await fetch(API + path, opts);
  if (r.status === 401) {
    document.getElementById('authScreen').style.display = 'flex';
    document.getElementById('appMain').style.display = 'none';
    throw new Error('登录已过期，请重新登录');
  }
  if (!r.ok) throw new Error((await r.json().catch(() => ({}))).detail || ('HTTP ' + r.status));
  return r.json();
}
const post = (p, body) => api(p, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body || {}) });
const put = (p, body) => api(p, { method: 'PUT', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body || {}) });
const del = (p) => api(p, { method: 'DELETE' });
const esc = (s) => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const money = (n) => '¥' + Number(n || 0).toFixed(2);
function toast(msg, type = '') {
  const t = document.getElementById('toast');
  t.textContent = msg; t.className = 'toast show ' + type;
  clearTimeout(t._t); t._t = setTimeout(() => t.className = 'toast', 2200);
}
function openModal(title, bodyHtml, footHtml) {
  document.getElementById('modalTitle').textContent = title;
  document.getElementById('modalBody').innerHTML = bodyHtml;
  document.getElementById('modalFoot').innerHTML = footHtml;
  document.getElementById('modal').style.display = 'flex';
}
function closeModal() { document.getElementById('modal').style.display = 'none'; }
function confirmDo(msg, fn) {
  openModal('请确认', `<div style="line-height:1.7">${esc(msg)}</div>`,
    `<button class="btn" onclick="closeModal()">取消</button><button class="btn btn-danger" id="cfmOk">确定</button>`);
  document.getElementById('cfmOk').onclick = () => { closeModal(); fn(); };
}

// ---------- 导航 ----------
const TITLES = { dashboard: '经营看板', messages: '消息会话', orders: '订单管理', simulate: '模拟测试',
  products: '商品管理', cards: '卡密库存', keywords: '自动回复', accounts: '闲鱼账号', settings: '系统设置', logs: '运行日志' };
document.getElementById('nav').addEventListener('click', e => {
  const item = e.target.closest('.nav-item'); if (!item) return;
  document.querySelectorAll('.nav-item').forEach(n => n.classList.remove('active'));
  item.classList.add('active');
  currentPage = item.dataset.page;
  document.getElementById('pageTitle').textContent = TITLES[currentPage];
  render();
});
function render() {
  const fn = { dashboard: pageDashboard, messages: pageMessages, orders: pageOrders, simulate: pageSimulate,
    products: pageProducts, cards: pageCards, keywords: pageKeywords, accounts: pageAccounts, settings: pageSettings, logs: pageLogs }[currentPage];
  fn && fn();
}
function refresh() { render(); }

// ---------- 仪表盘 ----------
async function pageDashboard() {
  const c = document.getElementById('content');
  c.innerHTML = '<div class="empty">加载中…</div>';
  const d = await api('/api/dashboard');
  const on = d.auto_reply === 'on' && d.auto_delivery === 'on';
  c.innerHTML = `
    <div class="cards-grid">
      <div class="stat-card"><div class="label">💰 累计营收</div><div class="value c-green">${money(d.revenue)}</div><div class="sub">今日 ${money(d.today_revenue)}</div></div>
      <div class="stat-card"><div class="label">📦 订单总数</div><div class="value c-accent">${d.orders}</div><div class="sub">今日 ${d.today_orders} 单</div></div>
      <div class="stat-card"><div class="label">🎫 可用卡密</div><div class="value c-purple">${d.cards_unused}</div><div class="sub">已用 ${d.cards_used}</div></div>
      <div class="stat-card"><div class="label">🏷️ 在售商品</div><div class="value c-amber">${d.products}</div><div class="sub">种</div></div>
    </div>
    <div class="panel">
      <div class="panel-head"><span>自动化状态</span><span class="sub">核心开关</span></div>
      <div class="panel-body">
        <div class="two-col">
          <div class="stat-card" style="margin:0">
            <div class="label">💬 自动回复</div>
            <div class="value ${d.auto_reply==='on'?'c-green':'c-red'}" style="font-size:20px;margin-top:10px">${d.auto_reply==='on'?'运行中':'已关闭'}</div>
          </div>
          <div class="stat-card" style="margin:0">
            <div class="label">📤 自动发货</div>
            <div class="value ${d.auto_delivery==='on'?'c-green':'c-red'}" style="font-size:20px;margin-top:10px">${d.auto_delivery==='on'?'运行中':'已关闭'}</div>
          </div>
        </div>
        ${d.low_stock.length ? `<div style="margin-top:16px;padding:12px 14px;background:rgba(255,181,71,.1);border:1px solid var(--amber);border-radius:8px;font-size:13px">⚠️ 低库存预警：${d.low_stock.map(x=>`分组 [${esc(x.group_name)}] 仅剩 ${x.n} 张`).join('，')}</div>` : ''}
      </div>
    </div>
    <div class="two-col">
      <div class="panel">
        <div class="panel-head"><span>最近订单</span><a class="sub" style="cursor:pointer;color:var(--accent)" onclick="go('orders')">查看全部 →</a></div>
        <div class="panel-body" style="padding:0">
          ${d.recent_orders.length ? `<table><thead><tr><th>订单号</th><th>买家</th><th>商品</th><th>金额</th><th>状态</th></tr></thead><tbody>
            ${d.recent_orders.map(o=>`<tr><td class="code-cell">${esc(o.order_no)}</td><td>${esc(o.buyer)}</td><td>${esc(o.product_name)}</td><td>${money(o.price)}</td><td>${statusTag(o.status)}</td></tr>`).join('')}
          </tbody></table>` : '<div class="empty">暂无订单，去「模拟测试」下一单试试</div>'}
        </div>
      </div>
      <div class="panel">
        <div class="panel-head"><span>最近动态</span><a class="sub" style="cursor:pointer;color:var(--accent)" onclick="go('logs')">全部日志 →</a></div>
        <div class="panel-body" style="padding:8px 18px">
          ${d.recent_logs.length ? d.recent_logs.map(l=>`<div class="log-line"><span class="t">${esc(l.created_at)}</span><span class="lv ${l.level==='warn'?'c-amber':''}">${esc(l.type)}</span><span>${esc(l.message)}</span></div>`).join('') : '<div class="empty">暂无日志</div>'}
        </div>
      </div>
    </div>`;
}
function go(page) { document.querySelector(`.nav-item[data-page="${page}"]`).click(); }
function statusTag(s) { return `<span class="tag ${s==='shipped'?'tag-green':s==='pending'?'tag-amber':'tag-gray'}">${s==='shipped'?'已发货':s==='pending'?'待处理':s==='cancelled'?'已取消':s}</span>`; }

// ---------- 商品 ----------
async function pageProducts() {
  const list = await api('/api/products');
  cache.products = list;
  document.getElementById('content').innerHTML = `
    <div class="toolbar"><button class="btn btn-primary" onclick="editProduct()">＋ 新增商品</button><span class="spacer"></span><span class="sub" style="color:var(--muted)">共 ${list.length} 个商品</span></div>
    <div class="panel"><div class="panel-body" style="padding:0">
      ${list.length ? `<table><thead><tr><th>商品</th><th>规格</th><th>价格</th><th>发货方式</th><th>关联/内容</th><th>状态</th><th>操作</th></tr></thead><tbody>
      ${list.map(p=>`<tr>
        <td><b>${esc(p.name)}</b></td><td>${esc(p.spec)||'-'}</td><td>${money(p.price)}</td>
        <td>${p.delivery_type==='code'?'<span class="tag tag-purple">卡密</span>':'<span class="tag tag-blue">固定内容</span>'}</td>
        <td class="code-cell">${esc(p.delivery_type==='code'?('分组 '+p.card_group):p.delivery_content)}</td>
        <td>${p.status==='on'?'<span class="tag tag-green">在售</span>':'<span class="tag tag-gray">下架</span>'}</td>
        <td><button class="btn btn-sm" onclick="editProduct(${p.id})">编辑</button> <button class="btn btn-sm btn-danger" onclick="delProduct(${p.id})">删除</button></td>
      </tr>`).join('')}</tbody></table>` : '<div class="empty">暂无商品</div>'}
    </div></div>`;
}
function editProduct(id) {
  const p = id ? cache.products?.find(x=>x.id===id) : null;
  openModal(id?'编辑商品':'新增商品', `
    <div class="form-row"><label>商品名称 *</label><input id="f_name" value="${esc(p?.name||'')}"></div>
    <div class="grid-2">
      <div class="form-row"><label>价格（元）</label><input id="f_price" type="number" step="0.01" value="${p?.price??0}"></div>
      <div class="form-row"><label>规格</label><input id="f_spec" value="${esc(p?.spec||'')}" placeholder="如：30天"></div>
    </div>
    <div class="form-row"><label>发货方式</label><select id="f_type" onchange="toggleDelivery()">
      <option value="code" ${p?.delivery_type==='code'?'selected':''}>卡密（从库存自动发一张）</option>
      <option value="fixed" ${p?.delivery_type==='fixed'?'selected':''}>固定内容（下载链接/说明）</option>
    </select></div>
    <div class="form-row" id="row_group"><label>卡密分组名</label><input id="f_group" value="${esc(p?.card_group||'')}" placeholder="如：vip"><div class="form-hint">自动发货时会从该分组取一张未使用的卡密</div></div>
    <div class="form-row" id="row_content" style="display:none"><label>固定发货内容</label><textarea id="f_content" placeholder="下载链接、使用说明等">${esc(p?.delivery_content||'')}</textarea></div>
    <div class="form-row"><label>状态</label><select id="f_status"><option value="on" ${p?.status!=='off'?'selected':''}>在售</option><option value="off" ${p?.status==='off'?'selected':''}>下架</option></select></div>
  `, `<button class="btn" onclick="closeModal()">取消</button><button class="btn btn-primary" id="saveBtn">保存</button>`);
  toggleDelivery();
  document.getElementById('saveBtn').onclick = async () => {
    const body = { name: f_name.value.trim(), price: parseFloat(f_price.value)||0, spec: f_spec.value.trim(),
      delivery_type: f_type.value, delivery_content: f_content.value, card_group: f_group.value.trim(), status: f_status.value };
    if (!body.name) return toast('请填商品名称', 'err');
    try { id ? await put('/api/products/'+id, body) : await post('/api/products', body);
      toast('已保存','ok'); closeModal(); refresh(); } catch(e){ toast(e.message,'err'); }
  };
}
function toggleDelivery(){ const t=document.getElementById('f_type'); if(!t)return;
  document.getElementById('row_group').style.display = t.value==='code'?'':'none';
  document.getElementById('row_content').style.display = t.value==='fixed'?'':'none'; }
async function delProduct(id){ confirmDo('确定删除此商品？', async()=>{ await del('/api/products/'+id); toast('已删除','ok'); refresh(); }); }

// ---------- 卡密 ----------
async function pageCards() {
  const [list, groups] = await Promise.all([api('/api/cards'), api('/api/card_groups')]);
  cache.cards = list;
  document.getElementById('content').innerHTML = `
    <div class="toolbar"><button class="btn btn-primary" onclick="importCardModal()">＋ 批量导入卡密</button>
      <select class="search" id="filterGroup" onchange="filterCards()" style="width:160px">
        <option value="">全部分组</option>${groups.map(g=>`<option value="${esc(g.group_name)}">${esc(g.group_name)} (${g.unused})</option>`).join('')}
      </select>
      <select class="search" id="filterStatus" onchange="filterCards()" style="width:130px">
        <option value="">全部状态</option><option value="unused">未使用</option><option value="used">已使用</option>
      </select>
      <span class="spacer"></span><button class="btn" onclick="refresh()">🔄 刷新</button>
    </div>
    <div class="cards-grid" style="grid-template-columns:repeat(auto-fit,minmax(150px,1fr))">
      ${groups.map(g=>`<div class="stat-card"><div class="label">🎫 ${esc(g.group_name)}</div><div class="value c-purple" style="font-size:22px">${g.unused}</div><div class="sub">可用 / 已用 ${g.used}</div></div>`).join('') || '<div class="empty" style="grid-column:1/-1">暂无卡密分组</div>'}
    </div>
    <div class="panel"><div class="panel-body" style="padding:0" id="cardTable"></div></div>`;
  renderCardTable(list);
}
function renderCardTable(list){
  document.getElementById('cardTable').innerHTML = list.length ? `<table><thead><tr><th>ID</th><th>分组</th><th>卡密</th><th>状态</th><th>关联订单</th><th>使用时间</th><th></th></tr></thead><tbody>
    ${list.map(c=>`<tr><td>#${c.id}</td><td><span class="tag tag-blue">${esc(c.group_name)}</span></td>
      <td class="code-cell">${esc(c.code)}</td><td>${c.status==='unused'?'<span class="tag tag-green">未使用</span>':'<span class="tag tag-gray">已使用</span>'}</td>
      <td class="code-cell">${esc(c.order_no)||'-'}</td><td>${esc(c.used_at)||'-'}</td>
      <td><button class="btn btn-sm btn-danger" onclick="delCard(${c.id})">删除</button></td></tr>`).join('')}
    </tbody></table>` : '<div class="empty">没有符合条件的卡密</div>';
}
async function filterCards(){
  const g=document.getElementById('filterGroup').value, s=document.getElementById('filterStatus').value;
  const list=await api(`/api/cards?group=${encodeURIComponent(g)}&status=${encodeURIComponent(s)}`);
  renderCardTable(list);
}
function importCardModal(){
  openModal('批量导入卡密', `
    <div class="form-row"><label>分组名称 *</label><input id="f_group" placeholder="如：vip（与商品里的分组名一致）"></div>
    <div class="form-row"><label>卡密列表 *</label><textarea id="f_codes" placeholder="每行一张卡密，例如：&#10;VIP-2024-0001&#10;VIP-2024-0002&#10;也支持 卡密,备注 格式（取逗号前为卡密）" style="min-height:160px"></textarea></div>
    <div class="form-hint">重复卡密会自动跳过（幂等），不会重复导入。</div>
  `, `<button class="btn" onclick="closeModal()">取消</button><button class="btn btn-primary" id="saveBtn">导入</button>`);
  document.getElementById('saveBtn').onclick = async()=>{
    if(!f_group.value.trim()||!f_codes.value.trim()) return toast('请填分组和卡密','err');
    try{ const r=await post('/api/cards/import',{group_name:f_group.value.trim(),codes:f_codes.value});
      toast(`导入成功：新增 ${r.added}，跳过 ${r.skipped}`,'ok'); closeModal(); refresh(); }catch(e){toast(e.message,'err');}
  };
}
async function delCard(id){ confirmDo('确定删除这张卡密？', async()=>{ await del('/api/cards/'+id); toast('已删除','ok'); refresh(); }); }

// ---------- 关键词 ----------
async function pageKeywords() {
  const list = await api('/api/keywords');
  document.getElementById('content').innerHTML = `
    <div class="toolbar"><button class="btn btn-primary" onclick="editKeyword()">＋ 新增关键词</button><span class="spacer"></span><span style="color:var(--muted);font-size:12px">按优先级从高到低匹配，命中即回复</span></div>
    <div class="panel"><div class="panel-body" style="padding:0">
      ${list.length ? `<table><thead><tr><th>优先级</th><th>关键词</th><th>匹配方式</th><th>自动回复内容</th><th>状态</th><th>操作</th></tr></thead><tbody>
      ${list.map(k=>`<tr><td>${k.priority}</td><td><b>${esc(k.keyword)}</b></td>
        <td>${k.match_type==='exact'?'<span class="tag tag-gray">精确</span>':'<span class="tag tag-blue">包含</span>'}</td>
        <td style="max-width:300px">${esc(k.reply)}</td>
        <td>${k.status==='on'?'<span class="tag tag-green">启用</span>':'<span class="tag tag-gray">停用</span>'}</td>
        <td><button class="btn btn-sm" onclick="editKeyword(${k.id})">编辑</button> <button class="btn btn-sm btn-danger" onclick="delKeyword(${k.id})">删除</button></td></tr>`).join('')}
      </tbody></table>` : '<div class="empty">暂无关键词规则</div>'}
    </div></div>`;
  cache.keywords = list;
}
function editKeyword(id) {
  const k = id ? cache.keywords?.find(x=>x.id===id) : null;
  openModal(id?'编辑关键词':'新增关键词', `
    <div class="form-row"><label>关键词 *</label><input id="f_kw" value="${esc(k?.keyword||'')}" placeholder="如：在吗"></div>
    <div class="form-row"><label>自动回复内容 *</label><textarea id="f_reply" placeholder="买家发来该关键词时回复的内容">${esc(k?.reply||'')}</textarea></div>
    <div class="grid-2">
      <div class="form-row"><label>匹配方式</label><select id="f_match"><option value="contains" ${k?.match_type!=='exact'?'selected':''}>包含（消息里含该词）</option><option value="exact" ${k?.match_type==='exact'?'selected':''}>精确（消息完全等于）</option></select></div>
      <div class="form-row"><label>优先级</label><input id="f_pri" type="number" value="${k?.priority??0}"><div class="form-hint">数字越大越优先</div></div>
    </div>
    <div class="form-row"><label>状态</label><select id="f_status"><option value="on" ${k?.status!=='off'?'selected':''}>启用</option><option value="off" ${k?.status==='off'?'selected':''}>停用</option></select></div>
  `, `<button class="btn" onclick="closeModal()">取消</button><button class="btn btn-primary" id="saveBtn">保存</button>`);
  document.getElementById('saveBtn').onclick = async()=>{
    const body={keyword:f_kw.value.trim(),reply:f_reply.value.trim(),match_type:f_match.value,priority:parseInt(f_pri.value)||0,status:f_status.value};
    if(!body.keyword||!body.reply) return toast('请填关键词和回复','err');
    try{ id?await put('/api/keywords/'+id,body):await post('/api/keywords',body); toast('已保存','ok'); closeModal(); refresh(); }catch(e){toast(e.message,'err');}
  };
}
async function delKeyword(id){ confirmDo('确定删除此规则？',async()=>{ await del('/api/keywords/'+id); toast('已删除','ok'); refresh(); }); }

// ---------- 订单 ----------
async function pageOrders() {
  const list = await api('/api/orders');
  document.getElementById('content').innerHTML = `
    <div class="toolbar"><span style="color:var(--muted);font-size:12px">共 ${list.length} 个订单 · 已发货 ${list.filter(o=>o.status==='shipped').length}</span><span class="spacer"></span><button class="btn" onclick="refresh()">🔄 刷新</button></div>
    <div class="panel"><div class="panel-body" style="padding:0">
      ${list.length ? `<table><thead><tr><th>订单号</th><th>买家</th><th>商品</th><th>金额</th><th>来源</th><th>状态</th><th>发货内容</th><th>时间</th><th>操作</th></tr></thead><tbody>
      ${list.map(o=>`<tr><td class="code-cell"><b>${esc(o.order_no)}</b></td><td>${esc(o.buyer)}</td><td>${esc(o.product_name)}</td><td>${money(o.price)}</td>
        <td>${esc(o.source)}</td><td>${statusTag(o.status)}</td><td class="code-cell">${esc(o.delivery_content)||'-'}</td>
        <td style="font-size:11px;color:var(--muted)">${esc(o.created_at)}</td>
        <td>${o.status==='pending'?`<button class="btn btn-sm btn-primary" onclick="shipOrder(${o.id})">手动发货</button>`:''}
          <button class="btn btn-sm btn-danger" onclick="delOrder(${o.id})">删</button></td></tr>`).join('')}
      </tbody></table>` : '<div class="empty">暂无订单，去「模拟测试」下一单试试</div>'}
    </div></div>`;
}
async function shipOrder(id){ const r=await post('/api/orders/'+id+'/ship'); toast(r.msg,r.ok?'ok':'err'); refresh(); }
async function delOrder(id){ confirmDo('确定删除此订单？',async()=>{ await del('/api/orders/'+id); toast('已删除','ok'); refresh(); }); }

// ---------- 消息 ----------
async function pageMessages() {
  const [sessions, msgs] = await Promise.all([api('/api/sessions'), api('/api/messages')]);
  document.getElementById('content').innerHTML = `
    <div class="two-col" style="grid-template-columns:260px 1fr">
      <div class="panel"><div class="panel-head"><span>会话列表</span></div><div class="panel-body" style="padding:0">
        ${sessions.length ? sessions.map(s=>`<div style="padding:12px 16px;border-bottom:1px solid var(--line);cursor:pointer" onclick="loadSession('${esc(s.session_id)}')">
          <div style="display:flex;justify-content:space-between"><b>${esc(s.buyer)}</b><span style="font-size:11px;color:var(--muted)">${esc(s.last_at)}</span></div>
          <div style="font-size:12px;color:var(--muted);margin-top:4px">${s.cnt} 条消息 · ${esc(s.session_id)}</div></div>`).join('') : '<div class="empty">暂无会话</div>'}
      </div></div>
      <div class="panel"><div class="panel-head"><span>消息记录</span><span class="sub" id="msgTitle">全部消息（最新在上）</span></div>
        <div class="panel-body" id="msgBox" style="max-height:560px;overflow-y:auto">
          ${renderMsgs(msgs)}
        </div>
      </div>
    </div>`;
}
function renderMsgs(msgs){
  return msgs.length ? msgs.slice().reverse().map(m=>`<div class="msg ${m.direction==='out'?'out':''}">
    <div class="avatar">${m.direction==='out'?'🤖':'👤'}</div>
    <div><div class="bubble">${esc(m.content)}</div>
      <div class="meta">${esc(m.buyer)} · ${esc(m.created_at)} ${m.reply_type?`· ${m.reply_type==='keyword'?'<span class="c-accent">关键词回复</span>':m.reply_type==='default'?'默认回复':''}`:''}</div>
    </div></div>`).join('') : '<div class="empty">暂无消息</div>';
}
async function loadSession(sid){ const msgs=await api('/api/messages?session_id='+encodeURIComponent(sid));
  document.getElementById('msgTitle').textContent='会话 '+sid;
  document.getElementById('msgBox').innerHTML=renderMsgs(msgs); }

// ---------- 模拟测试 ----------
async function pageSimulate() {
  const products = await api('/api/products');
  document.getElementById('content').innerHTML = `
    <div class="two-col">
      <div class="panel">
        <div class="panel-head"><span>💬 模拟买家消息</span><span class="sub">验证自动回复</span></div>
        <div class="panel-body">
          <div class="form-row"><label>买家昵称</label><input id="sim_buyer" value="测试买家"></div>
          <div class="form-row"><label>消息内容</label><input id="sim_content" placeholder="试试输入：在吗 / 多少钱 / 随便问问" value="在吗"></div>
          <button class="btn btn-primary" onclick="simMessage()">发送并触发自动回复</button>
        </div>
      </div>
      <div class="panel">
        <div class="panel-head"><span>📦 模拟买家下单</span><span class="sub">验证自动发货</span></div>
        <div class="panel-body">
          <div class="form-row"><label>商品</label><select id="sim_product">${products.map(p=>`<option value="${p.id}">${esc(p.name)} · ${money(p.price)}</option>`).join('')}</select></div>
          <div class="form-row"><label>买家昵称</label><input id="sim_obuyer" value="测试买家"></div>
          <div class="form-row"><label>订单号</label><input id="sim_orderno" value="SIM${Date.now().toString().slice(-8)}"><div class="form-hint">相同订单号重复提交会被幂等拦截</div></div>
          <button class="btn btn-primary" onclick="simOrder()">下单并触发自动发货</button>
        </div>
      </div>
    </div>
    <div class="panel"><div class="panel-head"><span>运行结果</span></div><div class="panel-body">
      <div class="result-box" id="simResult">点击上方按钮查看结果…</div>
    </div></div>`;
}
async function simMessage(){
  const r=await post('/api/messages',{buyer:sim_buyer.value||'买家',content:sim_content.value,session_id:'sim-'+Date.now()});
  document.getElementById('simResult').textContent = r.replied
    ? `✅ 自动回复成功\n回复类型：${r.type}\n回复内容：${r.reply}` : `⚠️ ${r.reply||'未回复'}`;
  toast('已触发','ok');
}
async function simOrder(){
  const r=await post('/api/orders',{order_no:sim_orderno.value,buyer:sim_obuyer.value,product_id:parseInt(sim_product.value),source:'simulate'});
  document.getElementById('simResult').textContent = `${r.ok?'✅':'⚠️'} ${r.msg}\n${r.content?'发货内容：'+r.content:''}`;
  toast(r.msg,r.ok?'ok':'err');
}

// ---------- 闲鱼账号 ----------
async function pageAccounts() {
  const list = await api('/api/accounts');
  cache.accounts = list;
  document.getElementById('content').innerHTML = `
    <div class="panel">
      <div class="panel-head"><span>🐟 闲鱼账号</span><span class="sub">控制端账号 · Cookie 仅存本机数据库</span></div>
      <div class="panel-body" style="font-size:13px;line-height:1.9;color:var(--muted)">
        这里管理用于自动化的闲鱼账号。<b style="color:var(--amber)">本精简版不内置真实闲鱼登录协议</b>（扫码/滑块/风控），
        请在此填入你已登录好的浏览器 Cookie（<code>document.cookie</code>），对接层会用该 Cookie 操作账号。
        建议用小号测试，注意账号安全与平台规则。
      </div>
    </div>
    <div class="toolbar"><button class="btn btn-primary" onclick="editAccount()">＋ 添加闲鱼账号</button>
      <span class="spacer"></span><span class="sub" style="color:var(--muted)">共 ${list.length} 个账号</span></div>
    <div class="panel"><div class="panel-body" style="padding:0">
      ${list.length ? `<table><thead><tr><th>备注名</th><th>账号</th><th>状态</th><th>备注</th><th>Cookie</th><th>更新时间</th><th>操作</th></tr></thead><tbody>
      ${list.map(a=>`<tr>
        <td><b>${esc(a.alias)||'-'}</b></td><td>${esc(a.account)||'-'}</td>
        <td>${a.status==='online'?'<span class="tag tag-green">在线</span>':a.status==='error'?'<span class="tag tag-red">异常</span>':'<span class="tag tag-gray">离线</span>'}</td>
        <td>${esc(a.note)||'-'}</td>
        <td class="code-cell" title="${esc(a.cookie)}">${a.cookie?esc(a.cookie).slice(0,28)+'…':'-'}</td>
        <td style="font-size:11px;color:var(--muted)">${esc(a.updated_at)}</td>
        <td><button class="btn btn-sm" onclick="editAccount(${a.id})">编辑</button> <button class="btn btn-sm btn-danger" onclick="delAccount(${a.id})">删除</button></td>
      </tr>`).join('')}</tbody></table>` : '<div class="empty">暂无闲鱼账号，点「添加闲鱼账号」开始配置</div>'}
    </div></div>`;
}
function editAccount(id) {
  const a = id ? cache.accounts?.find(x=>x.id===id) : null;
  openModal(id?'编辑闲鱼账号':'添加闲鱼账号', `
    <div class="grid-2">
      <div class="form-row"><label>备注名</label><input id="f_alias" value="${esc(a?.alias||'')}" placeholder="如：主号"></div>
      <div class="form-row"><label>账号（手机号/昵称）</label><input id="f_account" value="${esc(a?.account||'')}" placeholder="如：138****8888"></div>
    </div>
    <div class="form-row"><label>Cookie（document.cookie 完整内容）</label>
      <textarea id="f_cookie" placeholder="从已登录闲鱼的浏览器控制台执行 document.cookie 复制粘贴" style="min-height:110px">${esc(a?.cookie||'')}</textarea>
      <div class="form-hint">仅保存在本机数据库，不会外发。Cookie 会过期，登录后需重新更新。</div></div>
    <div class="grid-2">
      <div class="form-row"><label>状态</label><select id="f_status">
        <option value="offline" ${a?.status==='offline'?'selected':''}>离线</option>
        <option value="online" ${a?.status==='online'?'selected':''}>在线</option>
        <option value="error" ${a?.status==='error'?'selected':''}>异常</option></select></div>
      <div class="form-row"><label>备注</label><input id="f_note" value="${esc(a?.note||'')}"></div>
    </div>
  `, `<button class="btn" onclick="closeModal()">取消</button><button class="btn btn-primary" id="saveBtn">保存</button>`);
  document.getElementById('saveBtn').onclick = async () => {
    const body = { alias: f_alias.value.trim(), account: f_account.value.trim(), cookie: f_cookie.value.trim(),
      status: f_status.value, note: f_note.value.trim() };
    try { id ? await put('/api/accounts/'+id, body) : await post('/api/accounts', body);
      toast('已保存','ok'); closeModal(); refresh(); } catch(e){ toast(e.message,'err'); }
  };
}
async function delAccount(id){ confirmDo('确定删除此闲鱼账号？', async()=>{ await del('/api/accounts/'+id); toast('已删除','ok'); refresh(); }); }

// ---------- 设置 ----------
async function pageSettings() {
  const s = await api('/api/settings');
  document.getElementById('content').innerHTML = `
    <div class="panel"><div class="panel-head"><span>自动化开关</span><span class="sub">修改后立即生效</span></div><div class="panel-body">
      <div class="switch-row"><div><div><b>💬 自动回复</b></div><div class="desc">收到买家消息时自动按关键词/默认回复</div></div>
        <div class="switch ${s.auto_reply==='on'?'on':''}" id="sw_reply" onclick="toggleSwitch('sw_reply','auto_reply')"></div></div>
      <div class="switch-row"><div><div><b>📤 自动发货</b></div><div class="desc">订单产生时自动发卡密/固定内容</div></div>
        <div class="switch ${s.auto_delivery==='on'?'on':''}" id="sw_delivery" onclick="toggleSwitch('sw_delivery','auto_delivery')"></div></div>
    </div></div>
    <div class="panel"><div class="panel-head"><span>默认回复文案</span><span class="sub">关键词都没命中时发送</span></div><div class="panel-body">
      <div class="form-row"><input id="set_default" value="${esc(s.default_reply||'')}" placeholder="您好，稍等一下哦～"></div>
      <div class="form-row"><label>店铺名称</label><input id="set_seller" value="${esc(s.seller_name||'')}"></div>
      <button class="btn btn-primary" onclick="saveSettings()">保存设置</button>
    </div></div>`;
  cache.settings = s;
}
async function toggleSwitch(id,key){
  const el=document.getElementById(id); const nv=el.classList.contains('on')?'off':'on';
  el.classList.toggle('on', nv==='on');
  await post('/api/settings',{settings:{[key]:nv}}); toast(`${key} 已${nv==='on'?'开启':'关闭'}`,'ok');
}
async function saveSettings(){
  await post('/api/settings',{settings:{default_reply:set_default.value,seller_name:set_seller.value}});
  toast('已保存','ok');
}

// ---------- 日志 ----------
async function pageLogs() {
  const list = await api('/api/logs');
  document.getElementById('content').innerHTML = `
    <div class="toolbar"><span style="color:var(--muted);font-size:12px">共 ${list.length} 条</span><span class="spacer"></span>
      <button class="btn" onclick="refresh()">🔄 刷新</button>
      <button class="btn btn-danger" onclick="clearLogs()">清空日志</button></div>
    <div class="panel"><div class="panel-body">
      ${list.length ? list.map(l=>`<div class="log-line"><span class="t">${esc(l.created_at)}</span>
        <span class="lv ${l.level==='warn'?'c-amber':''} tag ${l.type==='delivery'?'tag-green':l.type==='reply'?'tag-blue':l.type==='card'?'tag-purple':'tag-gray'}">${esc(l.type)}</span>
        <span>${esc(l.message)}</span></div>`).join('') : '<div class="empty">暂无日志</div>'}
    </div></div>`;
}
async function clearLogs(){ confirmDo('确定清空所有日志？',async()=>{ await del('/api/logs'); toast('已清空','ok'); refresh(); }); }

// ---------- 启动 ----------
function tick(){ document.getElementById('clock').textContent = new Date().toLocaleString('zh-CN'); }
setInterval(tick, 1000); tick();
async function checkHealth(){
  try{ await api('/api/settings'); const d=document.getElementById('statusDot');
    d.className='status-dot on'; document.getElementById('statusText').textContent='服务运行中'; }
  catch(e){ const d=document.getElementById('statusDot'); d.className='status-dot off';
    document.getElementById('statusText').textContent='服务未连接'; }
}
// 由 index.html 的认证页在登录成功后调用 showApp() 触发渲染
window.__bootApp = function(){ render(); checkHealth(); };
