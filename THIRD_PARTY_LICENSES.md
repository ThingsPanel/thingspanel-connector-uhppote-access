# 第三方许可与上游核验

## 直接依赖

本连接器目录中独立新增的代码按 MIT 许可提供，见 [LICENSE](LICENSE)。该声明只适用于本目录新增的自有代码，不覆盖第三方依赖。

|依赖|固定版本|许可证|处理方式|
|---|---|---|---|
|`github.com/uhppoted/uhppote-core`|`v0.9.0`，提交 `90298790e570563fa548bf3d6b28cb47f44fc05a`|MIT|作为 Go 依赖使用，未复制或修改其源码，保留依赖版本和校验值于 `go.mod`、`go.sum`。再分发时应随依赖提供原始 MIT 声明。|
|`github.com/thingspanel/device-connector-sdk-go`|`v1.1.0`|Apache-2.0，官方追溯范围覆盖v1.1.0|ThingsPanel SDK；官方许可与范围声明见licenses/device-connector-sdk-go/。|
|`github.com/eclipse/paho.mqtt.golang`|`v1.5.0`|上游包内声明 EPL-2.0 与 EDL-1.0|MQTT 客户端。保留依赖本身许可，不并入本目录 MIT 声明。|

上游入口：

- [uhppote-core 仓库](https://github.com/uhppoted/uhppote-core)
- [v0.9.0 发布说明](https://github.com/uhppoted/uhppote-core/releases/tag/v0.9.0)
- [v0.9.0 MIT LICENSE](https://raw.githubusercontent.com/uhppoted/uhppote-core/v0.9.0/LICENSE)
- [迁移库 uhppoted-lib-go](https://codeberg.org/uhppoted/uhppoted-lib-go)

## 上游附加限制及迁移判断

`uhppote-core` README 自 v0.9.0 起标记后续版本将限内部使用，明确建议外部 Go 应用迁移到 `uhppoted-lib-go`。若继续使用，README 要求固定或 vendoring `v0.9.0`，并在[维护者讨论](https://github.com/uhppoted/uhppote-core/discussions/22)中说明使用情况。本插件按要求固定 `v0.9.0`，没有使用后续 `uhppote-core` 版本。本任务没有向上游发起讨论。

已核对迁移库的 README 与 v0.9.1 版本说明。上游文档说明它替代 `uhppote-core`，使用 MIT，且迁移后的版本要求 Go 1.27。当前可取得的 Go 模块归档只含项目说明和许可文件，没有可编译的 `src/uhppoted` 源码；直接访问 Codeberg 的 Git 克隆在本机遇到 TLS 错误。因而本次不能把迁移库纳入并实测。这里固定旧库是上游 README 明确列出的继续使用方式，不是绕开许可。后续应在迁移库源码可正常获取并通过兼容测试时迁移。

本任务没有向上游提交讨论或代码，也没有对第三方代码做复制、重授权或修改。商业分发前需随 `uhppote-core` 依赖履行 MIT 声明保留要求，保留已附的 ThingsPanel SDK 官方授权原文，并分别履行 Paho 的 EPL/EDL 要求。还需重新检查上游发布策略与 Go 工具链兼容情况。
