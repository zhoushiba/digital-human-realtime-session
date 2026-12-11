# Changelog

## V1.0.0 — 2026-12-11

- 发布首个可独立部署的 V1.0.0 版本，提供数字人实时会话状态服务。
- 会话状态机覆盖 idle / thinking / speaking / interrupted / ended，HTTP 控制面与 WebSocket 的 state.set 共用同一入口。
- 每个状态事件在会话内单调递增 seq，支持断线重连 resume 补发、心跳保活与慢客户端背压丢弃。
- 提供会话创建/详情/状态设置/事件回放/关闭等 HTTP 接口，并内置零依赖的浏览器演示页。
- 内置 pytest 测试（15 个用例），覆盖状态机、广播、resume、心跳、背压等关键路径。
