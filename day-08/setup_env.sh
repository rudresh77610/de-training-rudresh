#!/bin/bash
# Makes day-08/.env from .env.example and fills in what can be made for you.
# Run it once:   bash setup_env.sh
cd "$(dirname "$0")" || exit 1
if [ -f .env ]; then
  echo ".env already exists. Not changed."
  exit 0
fi
cp .env.example .env
python3 - <<PY
import re, secrets, subprocess, os
text = open(".env").read()
values = {
    "HOST_REPO_DIR": os.path.abspath(".."),
    "AIRFLOW_UID": str(os.getuid()),
    "AIRFLOW_DB_PASSWORD": secrets.token_hex(16),
    "AIRFLOW_SECRET": secrets.token_hex(32),
    "DB_USER": os.environ.get("USER", ""),
}
for name, value in values.items():
    text = re.sub(r"^" + name + r"=.*$", name + "=" + value, text, flags=re.M)
open(".env", "w").write(text)
PY
echo ".env created. Check DB_USER (your PostgreSQL user) and add DB_PASSWORD if you have one."
