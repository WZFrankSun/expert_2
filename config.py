# -*- coding: utf-8 -*-
"""连接级配置: /api/sp 对外服务地址、服务凭证与店铺/站点映射.

接口规格与运行说明见 README.md; 示例参数(SKU/目标价/选步)在各示例脚本顶部。
"""

import os


# ---- 本地 .env(已 gitignore) ----
# 必须先于下面的配置项执行, 否则读不到 .env 里的值; 已有的进程环境变量优先
def _load_local_env() -> None:
    env_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), '.env')
    if not os.path.isfile(env_path):
        return
    with open(env_path, encoding='utf-8') as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith('#') or '=' not in line:
                continue
            k, v = line.split('=', 1)
            os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


_load_local_env()

# ---- 服务地址(环境变量 SP_BASE_URL, 不设默认值, 避免请求发到非预期的环境) ----
BASE_URL = os.environ.get("SP_BASE_URL", "")
HTTP_TIMEOUT = 60

# ---- 服务凭证(X-API-Key, 环境变量 SP_API_KEY, 管理员签发, 可撤销/轮换) ----
API_KEY = os.environ.get("SP_API_KEY", "")

# ---- 店铺映射: 店铺名 -> shop_code 
SHOPS = {
    "H1-A1": "2b98ffeef1d311ea92d30242ac120002",
    "H2-A1": "553bb602f1d311eabb610242ac120002",
    "H3-A1": "7351bc2cf1d311ea82290242ac120002",
    "H4-A1": "972e4084f1d311eabd910242ac120002",
    "H5-A1": "f67817dea0d411ec87b70242ac120006",
    "S2-A1": "b9f42994f1d311ea9f4b0242ac120002",
    "S3-A1": "19d4a28a677b11ec9e900242ac120006",
    "S4-A1": "60b64114687411ecad5b0242ac120006",
    "X1-A1": "db711a82f1d311ea96ab0242ac120002",
    "X2-A1": "0320dd7ef1d411ea840d0242ac120002",
    "X3-A1": "841bf2be9ebd11ecb67d0242ac120006"
}

# ---- 站点映射: 站点码 -> marketplaceId(Amazon 官方固定值) ----
MARKETPLACES = {
    # 欧洲站
    "DE": "A1PA6795UKMFR9",
    "FR": "A13V1IB3VIYZZH",
    "GB": "A1F83G8C2ARO7P",
    "IT": "APJ6JRA9NG5V4",
    "ES": "A1RKKUPIHCS9HS",
    "BE": "AMEN7PMS3EDWL",
    "NL": "A1805IZSGTT6HS",
    "SE": "A2NODRKZP88ZB9",
    "PL": "A1C3SOZRARQ6R3",
    "IE": "A28R8C7NBKEWEA",
    "TR": "A33AVAJ2PDY3EV",
    # 北美站
    "US": "ATVPDKIKX0DER",
    "CA": "A2EUQ1WTGCTBG2",
    "MX": "A1AM78C64UM0Y8",
    # 远东站
    "JP": "A1VC38T7YXB528"
}
# 兼容别名: UK -> GB
MARKETPLACES["UK"] = MARKETPLACES["GB"]
