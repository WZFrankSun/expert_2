#!/bin/bash
# 首次初始化容器时创建受限测试账号：只对 pricing_test_ 前缀的库有权限。
set -euo pipefail
mysql -uroot -p"${MYSQL_ROOT_PASSWORD}" <<SQL
CREATE USER 'pricing_test'@'%' IDENTIFIED BY '${PRICING_TEST_MYSQL_PASSWORD}';
GRANT ALL PRIVILEGES ON \`pricing\_test\_%\`.* TO 'pricing_test'@'%';
SQL
