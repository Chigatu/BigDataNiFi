"""JSON-запросы к сервисам внутри сети Compose."""
import json
from urllib.request import Request, urlopen
from urllib.error import HTTPError


def call(url, method="GET", body=None, headers=None, timeout=90):
    data = None if body is None else json.dumps(body, ensure_ascii=False).encode("utf-8")
    request = Request(url, method=method, data=data,
                      headers={"Content-Type": "application/json", **(headers or {})})
    try:
        with urlopen(request, timeout=timeout) as response:
            result = response.read()
    except HTTPError as exc:
        raise RuntimeError(f"{method} {url}: {exc.code} {exc.read().decode()[:1600]}") from exc
    return json.loads(result) if result else None
