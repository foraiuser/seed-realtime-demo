# Seed-Realtime 本地实时音视频 Demo

本地网页通过后端代理连接火山引擎豆包 **Seed-Realtime 1.0** 实时音视频接口：

```text
wss://openspeech.bytedance.com/api/v3/realtime
```

## 功能

- 全双工麦克风语音对话，支持打断
- 摄像头画面输入：默认 JPEG、最高 2 FPS
- 屏幕共享输入：默认 JPEG、最高 2 FPS
- 上传单张图片作为画面输入
- 指定文本即时播报
- 可选的豆包联网搜索和网页来源展示
- 实时字幕、回答文本、事件流和 Logid 展示
- 按 Seed-Realtime 1.3.0.0 的 `response.created / response.canceled / response.done` 状态机处理播放

## 模型与协议

- 模型：`Doubao-Seed-Realtime-1.0`，会话固定值 `1.3.0.0`
- WebSocket：`wss://openspeech.bytedance.com/api/v3/realtime`
- 鉴权：`X-Api-Key`，只保存在本机后端
- 输入音频：16kHz、单声道、PCM16
- 输出音频：24kHz、单声道、PCM16
- 视频帧：`session.create` 请求顶层 `extension.video = {"frame_format": "JPEG", "frame_rate": 2}`（与 `session` 平级，不能放进 `session` 内部）
- 视频上行事件：`input_image_buffer.append`，`image` 为 Base64 编码图片，`frame_id` 用于追踪
- 强制判停：`input_audio_buffer.commit`
- 文本播报：`speech_text_buffer.commit`

## 安装与启动

在项目根目录执行以下命令，需要 Python 3.10 或更高版本。联网搜索还需要 `curl`。

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
```

运行以下命令，按提示输入开通 Seed-Realtime 服务的 API Key。输入时终端不会回显密钥。

```bash
.venv/bin/python server.py config --prompt-api-key
```

启动：

```bash
.venv/bin/python server.py serve --host 127.0.0.1 --port 8770
```

打开：

```text
http://127.0.0.1:8770
```

首次使用麦克风/摄像头/屏幕共享时，浏览器会请求对应权限。即使不开启麦克风，也可以使用摄像头、屏幕共享、上传图片和文本播报。

如果 Python 报上游 TLS 证书验证失败，请安装 Python 的 CA 证书，或用 `SSL_CERT_FILE` 指定系统 CA 证书文件。macOS 可使用 `SSL_CERT_FILE=/etc/ssl/cert.pem` 启动服务。

## 配置

本地配置默认保存在 `~/.trae/state/seed-realtime-demo/config.json`，也可以用 `SEED_REALTIME_DEMO_HOME` 指定配置目录。未配置实时语音 Key 时，应用可复用已有 Seeduplex 配置中的同源 Key。

```bash
.venv/bin/python server.py config \
  --voice 'zh_female_xiaohe_uranus_bigtts' \
  --instructions '你是一个简洁、自然的中文实时语音助手。'
```

使用联网搜索时，先在启动服务的终端环境中设置 `ASK_ECHO_SEARCH_INFINITY_API_KEY`，或在本机配置文件中设置 `search_api_key`。这两项都接收专用的豆包搜索 API Key。启动服务后，在页面勾选「联网搜索」并开始新会话。

## 目录

- `server.py`：本地 HTTP/SSE 代理，持有 API Key，代理到 Seed-Realtime WSS
- `realtime_transport.py`：WebSocket 传输封装
- `doubao_web_search.py`：可选的豆包搜索工具
- `static/index.html`、`static/app.js`、`static/style.css`：浏览器界面
- `static/audio-upload.js`：浏览器 PCM 上传队列

## 安全说明

- API Key 由本机后端读取，浏览器接口只返回配置状态
- 服务默认只监听 `127.0.0.1`，校验同源请求和上游 TLS 证书
- 启用的麦克风、摄像头、屏幕或图片输入会经本机后端发送给 Seed-Realtime API
- 不建议把本服务直接暴露到公网
