"""跨进程订单发货分布式锁（对齐 zhinianboke/xianyu-auto-reply 的 redis_client）。

设计要点（对照 GH common/db/redis_client.py）：
1. SET key value NX EX expire —— 原子获取，避免并发重复发货；
2. 释放时用 Lua 校验 value 再删 —— 防止误删别人的锁（锁过期后被别人持有）；
3. 支持短暂等待（blocking）；
4. Redis 不可用时自动降级：返回 acquired=False, degraded=True，让调用方
   依靠进程内 LOCK + 订单状态幂等继续工作（GH 同款降级设计，绝不因 Redis 挂掉停发货）。

本地进程内已有一把全局 LOCK（app.LOCK），本模块只补「跨进程」这一层。
"""
import os
import threading
import uuid
import time

# Redis 连接参数（环境变量可覆盖）
REDIS_HOST = os.getenv("XY_REDIS_HOST", "127.0.0.1")
REDIS_PORT = int(os.getenv("XY_REDIS_PORT", "6379"))
REDIS_DB = int(os.getenv("XY_REDIS_DB", "0"))
LOCK_PREFIX = "xy:ship:order:"
DEFAULT_EXPIRE = 120          # 锁默认 120 秒过期（GH 同款）
DEFAULT_WAIT = 3.0            # 默认等待 3 秒

_client = None
_client_lock = threading.Lock()
_degraded_logged = False

# Lua：仅当 value 匹配时才删除，避免误删他人锁（GH 安全释放同款）
_RELEASE_LUA = """
if redis.call('get', KEYS[1]) == ARGV[1] then
    return redis.call('del', KEYS[1])
else
    return 0
end
"""


def get_client():
    """懒加载 Redis 客户端；连接失败返回 None（触发降级）。"""
    global _client, _degraded_logged
    if _client is not None:
        return _client
    with _client_lock:
        if _client is not None:
            return _client
        try:
            import redis
            c = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=REDIS_DB,
                            socket_connect_timeout=0.5, socket_timeout=0.5,
                            decode_responses=True)
            c.ping()
            _client = c
            return _client
        except Exception as e:
            if not _degraded_logged:
                print(f"[redis_lock] Redis 不可用，降级为进程内锁+订单幂等：{e}")
                _degraded_logged = True
            return None


class ShipLock:
    """订单发货锁的句柄。with 语句使用后自动释放。"""

    def __init__(self, order_no, holder="", acquired=False, degraded=False, value=""):
        self.order_no = order_no
        self.holder = holder
        self.acquired = acquired       # 是否真正拿到 Redis 锁
        self.degraded = degraded       # 是否因 Redis 不可用降级
        self.value = value
        self.key = f"{LOCK_PREFIX}{order_no}"

    def release(self):
        if not self.acquired:
            return True
        c = get_client()
        if not c:
            return False
        try:
            c.eval(_RELEASE_LUA, 1, self.key, self.value)
            return True
        except Exception:
            return False

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.release()
        return False


def acquire(order_no: str, holder: str = "", expire: int = DEFAULT_EXPIRE,
            wait: float = DEFAULT_WAIT) -> ShipLock:
    """获取订单发货锁。

    返回 ShipLock：
      - acquired=True  拿到 Redis 锁，调用方负责 release；
      - acquired=False, degraded=True  Redis 不可用 → 降级（调用方用进程内 LOCK）；
      - acquired=False, degraded=False  锁被别人持有 → 调用方应跳过本单。
    """
    if not order_no:
        return ShipLock(order_no, holder, acquired=False, degraded=False)
    c = get_client()
    if not c:
        return ShipLock(order_no, holder, acquired=False, degraded=True)
    value = f"{holder}:{uuid.uuid4().hex}" if holder else uuid.uuid4().hex
    key = f"{LOCK_PREFIX}{order_no}"
    deadline = time.time() + max(0, wait)
    try:
        while True:
            if c.set(key, value, nx=True, ex=expire):
                return ShipLock(order_no, holder, acquired=True, value=value)
            if time.time() >= deadline:
                break
            time.sleep(0.1)
        # 等待超时：锁被别人持有
        return ShipLock(order_no, holder, acquired=False, degraded=False)
    except Exception as e:
        print(f"[redis_lock] 获取锁异常，降级：{e}")
        return ShipLock(order_no, holder, acquired=False, degraded=True)


def release(lock: ShipLock):
    if lock:
        lock.release()
