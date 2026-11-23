# 首条结果时间线诊断

使用已有固定模型和官方 Silero VAD 模型，在单一进程中通过真实 WebSocket/TCP gRPC 执行诊断。临时运行目录保存原始事件，结束后独立复算。模型 SDK 和平台要求沿用 workers/sherpa。

    curl -fL https://github.com/k2-fsa/sherpa-onnx/releases/download/asr-models/silero_vad.onnx -o /tmp/silero_vad.onnx
    python3 experiments/firsttext/run.py --model-dir "$MODEL_DIR" --vad-model /tmp/silero_vad.onnx
    python3 experiments/firsttext/analyze.py "$COLLECTION_DIR" --output /tmp/first-text-summary.json

VAD 固定 SHA-256 为 9e2449e1087496d8d4caba907f23e0bd3f78d91fa552479bb9c23ac09cbb1fd6。ASR 资产与既有校准逐份比对。普通 Go 测试不加载模型，诊断入口显式启用。序号只在单会话、不重连条件下关联，不改变协议。

复核器回归可使用采集目录，或解压后的证据目录：

    TIDE_FIRST_TEXT_FIXTURE="$COLLECTION_DIR" python3 -m unittest discover -s experiments/firsttext -p test_analyze.py

结果和边界见 [诊断报告](../../docs/experiments/results/first-text-latency-2026-11-23/README.md)。
