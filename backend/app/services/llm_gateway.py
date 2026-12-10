"""LLM 网关 · DeepSeek 统一接入

IT-012 新增：为「AI Agent 监督」提供真实大模型能力。
- 后端唯一 LLM 出口，OpenAI 兼容协议（/chat/completions）。
- API Key 从 config.LLM_API_KEY 读取（环境变量 / .env），严禁写死。
- 失败绝不臆造结果：返回 {ok:false, detail}，由调用方兜底降级。
- 无 Key / 未启用（LLM_ENABLED=0）时返回明确的未配置原因，不抛异常。
"""
import json
import urllib.request
import urllib.error
import ssl

from .. import config


def is_ready():
    """是否已配置可用（启用开关 + API Key 非空）。"""
    return bool(config.LLM_ENABLED and config.LLM_API_KEY)


def chat(
    messages,
    temperature=None,
    max_tokens=None,
    json_mode=True,
    model=None,
    timeout=60,
):
    """调用 DeepSeek 对话补全。

    messages: OpenAI 格式 [{role, content}, ...]
    返回 {ok:true, text, raw} 或 {ok:false, status, detail}
    """
    if not is_ready():
        return {
            "ok": False,
            "code": "not_configured",
            "detail": "后端尚未配置 DeepSeek API Key（quant-backend/.env 的 QUANT_LLM_API_KEY）。",
        }
    payload = {
        "model": model or config.LLM_MODEL,
        "messages": messages,
        "temperature": config.LLM_TEMPERATURE if temperature is None else temperature,
        "max_tokens": config.LLM_MAX_TOKENS if max_tokens is None else max_tokens,
    }
    if json_mode:
        payload["response_format"] = {"type": "json_object"}

    body = json.dumps(payload).encode("utf-8")
    url = config.LLM_BASE_URL.rstrip("/") + "/chat/completions"
    req = urllib.request.Request(
        url,
        data=body,
        headers={
            "Content-Type": "application/json",
            "Authorization": "Bearer " + config.LLM_API_KEY,
        },
        method="POST",
    )
    # 本机代理场景：自签名证书会拦截 HTTPS，按配置用非校验上下文直连。
    ctx = None
    if config.LLM_INSECURE_SSL:
        ctx = ssl._create_unverified_context()
    try:
        # 直接以自定义 context 打开（本机代理走非校验上下文）
        with urllib.request.urlopen(req, timeout=timeout, context=ctx) as resp:
            raw = json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        detail = _read_error(e)
        return {"ok": False, "status": e.code, "detail": detail}
    except urllib.error.URLError as e:
        return {"ok": False, "status": "net", "detail": f"网络异常：{getattr(e, 'reason', e)}"}
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "status": "err", "detail": str(e)[:300]}

    try:
        text = raw["choices"][0]["message"]["content"] or ""
    except Exception:  # noqa: BLE001
        return {"ok": False, "status": "parse", "detail": f"响应格式异常：{str(raw)[:300]}"}
    return {"ok": True, "text": text.strip(), "raw": raw}


def _read_error(e):
    """读取 HTTP 错误响应体（DeepSeek 错误信息）。"""
    try:
        return e.read().decode("utf-8")[:300]
    except Exception:  # noqa: BLE001
        return f"HTTP {e.code}"


def parse_json(text, default=None):
    """把 LLM 文本安全解析为 JSON；失败返回 default（绝不臆造）。"""
    if not text:
        return default
    t = text.strip()
    # 去掉可能的 ```json 围栏
    if t.startswith("```"):
        t = t.split("```", 2)[1] if t.count("```") >= 2 else t
        t = t.strip().lstrip("json").strip()
    try:
        return json.loads(t)
    except Exception:  # noqa: BLE001
        pass
    # 兼容：JSON 前有/后有杂质文字时，提取第一个 { 到最后一个 } 之间片段再试
    i, j = t.find("{"), t.rfind("}")
    if 0 <= i < j:
        try:
            return json.loads(t[i : j + 1])
        except Exception:  # noqa: BLE001
            pass
    return default