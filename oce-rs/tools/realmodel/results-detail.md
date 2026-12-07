| 基准 | 实现 | 模式 | score_pct | top1 | nDCG合计 | 耗时(s) | p50(ms) | p95(ms) | 峰值RSS(MB) | 错误 |
|---|---|---|---|---|---|---|---|---|---|---|
| cc-switch | python | embed | 61.08 | 53 | 69.15 | 2572.5 | 20483 | 29803 | 887.1 | 0 |
| cc-switch | python | rerank | 68.39 | 65 | 71.77 | 2145.0 | 19791 | 26280 | 829.6 | 0 |
| cc-switch | rust | embed | 64.62 | 58 | 71.24 | 104.5 | 85 | 100 | 174.3 | 0 |
| cc-switch | rust | rerank | 68.55 | 63 | 74.1 | 57.2 | 536 | 649 | 164.2 | 0 |
| flask | python | embed | 71.43 | 66 | 76.86 | 224.6 | 1390 | 4512 | 348.3 | 2 |
| flask | python | rerank | 79.21 | 77 | 81.41 | 195.8 | 1544 | 4786 | 324.2 | 1 |
| flask | rust | embed | 73.43 | 68 | 78.87 | 22.3 | 74 | 102 | 55.8 | 0 |
| flask | rust | rerank | 79.87 | 77 | 82.74 | 48.3 | 452 | 556 | 43.9 | 0 |

## flask / embed：按类别（Python | Rust）

| 类别 | 题数 | Top1 py | Top1 rs | nDCG py | nDCG rs |
|---|---|---|---|---|---|
| api_usage | 10 | 8 | 8 | 9.08 | 9.08 |
| architecture_understanding | 10 | 7 | 7 | 8.63 | 8.54 |
| call_chain | 10 | 6 | 6 | 7.96 | 7.68 |
| component_location | 10 | 8 | 8 | 8.51 | 8.37 |
| configuration_lookup | 10 | 7 | 7 | 7.68 | 7.92 |
| cross_language | 10 | 7 | 6 | 6.51 | 6.26 |
| error_handling | 10 | 6 | 7 | 7.21 | 8.37 |
| file_exact_match | 10 | 2 | 2 | 4.52 | 4.52 |
| semantic_feature | 10 | 7 | 9 | 8.02 | 9.39 |
| symbol_location | 10 | 8 | 8 | 8.75 | 8.73 |

两版 Top-1 不同的题（py→rs）：

- Q10 [semantic_feature] 模板加载时如何在应用和多个蓝图之间分发查找？ 期望=['src/flask/templating.py']
    py top3=['src/flask/debughelpers.py', 'src/flask/templating.py', 'src/flask/wrappers.py']
    rs top3=['src/flask/templating.py', 'src/flask/debughelpers.py', 'src/flask/sansio/app.py']
- Q100 [cross_language] JavaScript 示例里前端 fetch/XHR/jQuery 三种调用与后端处理视图分别在哪里？ 期望=['examples/javascript/js_example/views.py', 'examples/javascript/js_example/templates/base.html']
    py top3=['examples/javascript/js_example/views.py', 'examples/celery/src/task_app/templates/index.html', 'examples/javascript/js_example/templates/xhr.html']
    rs top3=['examples/javascript/js_example/templates/xhr.html', 'examples/javascript/js_example/templates/fetch.html', 'examples/javascript/README.rst']
- Q76 [semantic_feature] Flask 用于跨组件解耦通知的信号机制由哪些信号构成、在哪里定义？ 期望=['src/flask/signals.py']
    py top3=[]
    rs top3=['src/flask/signals.py', 'src/flask/__init__.py', 'src/flask/sansio/README.md']
- Q81 [error_handling] 声明哪些 HTTPException 应被自动捕获而非冒泡的配置项（`trap_http_exception`）在哪里？ 期望=['src/flask/sansio/app.py']
    py top3=[]
    rs top3=['src/flask/sansio/app.py', 'src/flask/app.py', 'src/flask/sansio/scaffold.py']
- Q91 [architecture_understanding] 解释 sansio（无 I/O 核心）设计动机与边界的说明文档在哪里？ 期望=['src/flask/sansio/README.md']
    py top3=['README.md', 'src/flask/sansio/README.md', 'src/flask/blueprints.py']
    rs top3=['src/flask/sansio/README.md', 'src/flask/blueprints.py', 'README.md']
- Q93 [architecture_understanding] Blueprint 的具体实现与其 sansio 基类分别在哪里？ 期望=['src/flask/blueprints.py', 'src/flask/sansio/blueprints.py']
    py top3=['src/flask/blueprints.py', 'src/flask/sansio/README.md', 'src/flask/debughelpers.py']
    rs top3=['src/flask/sansio/README.md', 'src/flask/blueprints.py', 'src/flask/sansio/blueprints.py']

## flask / rerank：按类别（Python | Rust）

| 类别 | 题数 | Top1 py | Top1 rs | nDCG py | nDCG rs |
|---|---|---|---|---|---|
| api_usage | 10 | 9 | 9 | 9.39 | 9.39 |
| architecture_understanding | 10 | 9 | 9 | 9.38 | 9.38 |
| call_chain | 10 | 9 | 9 | 9.01 | 9.01 |
| component_location | 10 | 9 | 9 | 9.27 | 9.27 |
| configuration_lookup | 10 | 7 | 8 | 7.63 | 8.63 |
| cross_language | 10 | 4 | 3 | 4.20 | 4.20 |
| error_handling | 10 | 9 | 9 | 9.39 | 9.39 |
| file_exact_match | 10 | 5 | 5 | 6.02 | 6.02 |
| semantic_feature | 10 | 9 | 9 | 9.49 | 9.49 |
| symbol_location | 10 | 7 | 7 | 7.63 | 7.96 |

两版 Top-1 不同的题（py→rs）：

- Q04 [configuration_lookup] Flask 应用的所有默认配置项（default_config）定义在哪里？ 期望=['src/flask/app.py']
    py top3=['src/flask/sansio/app.py', 'docs/config.rst', 'docs/logging.rst']
    rs top3=['src/flask/app.py', 'src/flask/sansio/app.py', 'docs/config.rst']
- Q41 [symbol_location] Flask 应用主类（Flask）定义在哪个文件？ 期望=['src/flask/app.py']
    py top3=['src/flask/app.py', 'src/flask/sansio/app.py', 'docs/tutorial/factory.rst']
    rs top3=['docs/tutorial/factory.rst', 'src/flask/__init__.py', 'examples/tutorial/flaskr/__init__.py']
- Q49 [symbol_location] JSONProvider（可插拔 JSON 序列化接口）定义在哪里？ 期望=['src/flask/json/provider.py']
    py top3=[]
    rs top3=['src/flask/json/provider.py', 'src/flask/json/__init__.py', 'src/flask/sansio/app.py']
- Q94 [cross_language] 教程登录视图与其对应的登录/注册模板分别在哪里？ 期望=['examples/tutorial/flaskr/auth.py', 'examples/tutorial/flaskr/templates/auth/login.html']
    py top3=['examples/tutorial/flaskr/templates/auth/login.html', 'docs/tutorial/templates.rst', 'docs/tutorial/views.rst']
    rs top3=['docs/tutorial/templates.rst', 'docs/tutorial/views.rst', 'docs/tutorial/static.rst']

## cc-switch / embed：按类别（Python | Rust）

| 类别 | 题数 | Top1 py | Top1 rs | nDCG py | nDCG rs |
|---|---|---|---|---|---|
| api_usage | 10 | 1 | 1 | 5.93 | 6.00 |
| architecture_understanding | 10 | 6 | 6 | 7.13 | 7.26 |
| call_chain | 10 | 6 | 10 | 6.29 | 6.88 |
| component_location | 10 | 4 | 5 | 7.04 | 7.35 |
| configuration_lookup | 10 | 4 | 4 | 7.18 | 6.62 |
| cross_language | 10 | 10 | 10 | 7.82 | 7.63 |
| error_handling | 10 | 4 | 4 | 6.20 | 6.39 |
| file_exact_match | 10 | 5 | 5 | 6.52 | 7.62 |
| semantic_feature | 10 | 3 | 3 | 5.18 | 5.62 |
| symbol_location | 10 | 10 | 10 | 9.86 | 9.86 |

两版 Top-1 不同的题（py→rs）：

- Q10 [semantic_feature] 自动启动功能的实现代码在哪里？ 期望=['src-tauri/src/auto_launch.rs']
    py top3=['src-tauri/src/auto_launch.rs', 'src-tauri/src/tray.rs', 'src-tauri/src/commands/settings.rs']
    rs top3=['src-tauri/src/tray.rs', 'src-tauri/src/commands/settings.rs', 'src-tauri/src/auto_launch.rs']
- Q11 [semantic_feature] Session 使用统计的计算逻辑在哪里？ 期望=['src-tauri/src/services/session_usage.rs']
    py top3=['src-tauri/src/services/session_usage_grokbuild.rs', 'src-tauri/src/services/session_usage.rs', 'src-tauri/src/services/usage_stats.rs']
    rs top3=['src-tauri/src/services/session_usage.rs', 'src-tauri/src/services/session_usage_grokbuild.rs', 'src-tauri/src/services/usage_stats.rs']
- Q41 [call_chain] 前端如何调用后端的 `add_provider` 命令？ 期望=['src/lib/api/providers.ts', 'src-tauri/src/commands/provider.rs']
    py top3=['src/hooks/useProviderActions.ts', 'src/lib/query/mutations.ts', 'src/lib/api/providers.ts']
    rs top3=['src-tauri/src/commands/provider.rs', 'src/hooks/useProviderActions.ts', 'src/lib/api/providers.ts']
- Q43 [call_chain] `copilot_get_models` 的调用路径是什么？ 期望=['src/lib/api/copilot.ts', 'src-tauri/src/lib.rs']
    py top3=['src/components/providers/forms/ClaudeFormFields.tsx', 'src-tauri/src/commands/copilot.rs', 'src/lib/api/copilot.ts']
    rs top3=['src-tauri/src/commands/copilot.rs', 'src/components/providers/forms/ClaudeFormFields.tsx', 'src/lib/api/copilot.ts']
- Q46 [call_chain] `delete_profile` 的完整执行路径？ 期望=['src/components/profiles/ProfileManageDialog.tsx', 'src/lib/api/profiles.ts']
    py top3=['src/lib/query/profiles.ts', 'src/lib/api/profiles.ts', 'src-tauri/src/services/profile.rs']
    rs top3=['src-tauri/src/commands/profile.rs', 'src-tauri/src/database/dao/profiles.rs', 'src/lib/query/profiles.ts']
- Q47 [call_chain] `enable_prompt` 的调用链？ 期望=['src/components/prompts/PromptToggle.tsx', 'src/lib/api/prompts.ts']
    py top3=['src/hooks/usePromptActions.ts', 'src-tauri/src/services/prompt.rs', 'src-tauri/src/proxy/providers/codex.rs']
    rs top3=['src-tauri/src/commands/prompt.rs', 'src-tauri/src/services/prompt.rs', 'src/hooks/usePromptActions.ts']
- Q66 [component_location] Markdown 编辑器组件是哪个？ 期望=['src/components/MarkdownEditor.tsx']
    py top3=['src/components/providers/forms/CodexConfigSections.tsx', 'src/components/MarkdownEditor.tsx', 'src/components/providers/forms/CommonConfigEditor.tsx']
    rs top3=['src/components/MarkdownEditor.tsx', 'src/components/providers/forms/CommonConfigEditor.tsx', 'src/components/providers/forms/CodexCommonConfigModal.tsx']

## cc-switch / rerank：按类别（Python | Rust）

| 类别 | 题数 | Top1 py | Top1 rs | nDCG py | nDCG rs |
|---|---|---|---|---|---|
| api_usage | 10 | 4 | 5 | 5.51 | 7.14 |
| architecture_understanding | 10 | 7 | 7 | 7.50 | 7.63 |
| call_chain | 10 | 7 | 6 | 6.49 | 6.51 |
| component_location | 10 | 7 | 7 | 7.63 | 8.06 |
| configuration_lookup | 10 | 7 | 5 | 8.76 | 6.76 |
| cross_language | 10 | 7 | 8 | 7.02 | 7.59 |
| error_handling | 10 | 6 | 6 | 6.63 | 6.63 |
| file_exact_match | 10 | 6 | 9 | 7.02 | 9.50 |
| semantic_feature | 10 | 5 | 5 | 5.58 | 6.25 |
| symbol_location | 10 | 9 | 5 | 9.63 | 8.02 |

两版 Top-1 不同的题（py→rs）：

- Q02 [file_exact_match] Node.js 的 package.json 在哪里？ 期望=['package.json']
    py top3=[]
    rs top3=['package.json']
- Q08 [semantic_feature] MCP 服务器配置的管理逻辑在哪里？ 期望=['src-tauri/src/services/mcp.rs', 'src/lib/api/mcp.ts']
    py top3=['src-tauri/src/services/mcp.rs', 'src-tauri/src/commands/mcp.rs', 'src/lib/api/mcp.ts']
    rs top3=['src-tauri/src/app_config.rs', 'src-tauri/src/services/mcp.rs', 'src/lib/api/mcp.ts']
- Q28 [cross_language] Provider 的前后端类型定义在哪里？ 期望=['src/types.ts', 'src-tauri/src/provider.rs']
    py top3=['src/config/constants.ts', 'src-tauri/src/proxy/providers/mod.rs', 'src-tauri/src/provider.rs']
    rs top3=['src-tauri/src/provider.rs', 'src/types.ts', 'src/lib/api/failover.ts']
- Q36 [symbol_location] `copilot_get_models` 的实现文件是？ 期望=['src-tauri/src/commands/copilot.rs']
    py top3=['src-tauri/src/commands/copilot.rs', 'src/components/providers/forms/ClaudeFormFields.tsx', 'src-tauri/src/proxy/providers/copilot_auth.rs']
    rs top3=['src/components/providers/forms/ClaudeFormFields.tsx', 'src-tauri/src/commands/copilot.rs', 'src-tauri/src/proxy/providers/copilot_auth.rs']
- Q38 [symbol_location] `get_app_config_path` 函数在哪个文件？ 期望=['src-tauri/src/commands/config.rs']
    py top3=['src-tauri/src/commands/config.rs', 'src-tauri/src/config.rs', 'src-tauri/src/app_store.rs']
    rs top3=['src-tauri/src/config.rs', 'src-tauri/src/commands/config.rs', 'src-tauri/src/app_store.rs']
- Q39 [symbol_location] `delete_profile` 函数的实现位置？ 期望=['src-tauri/src/commands/profile.rs']
    py top3=['src-tauri/src/commands/profile.rs', 'src/lib/api/profiles.ts', 'src-tauri/src/database/dao/profiles.rs']
    rs top3=['src/lib/api/profiles.ts', 'src-tauri/src/commands/profile.rs', 'src-tauri/src/database/dao/profiles.rs']
- Q40 [symbol_location] `enable_prompt` 函数在哪里定义？ 期望=['src-tauri/src/commands/prompt.rs']
    py top3=['src-tauri/src/commands/prompt.rs', 'src-tauri/src/services/prompt.rs', 'src/hooks/usePromptActions.ts']
    rs top3=['src-tauri/src/services/prompt.rs', 'src/hooks/usePromptActions.ts', 'src-tauri/src/commands/prompt.rs']
- Q43 [call_chain] `copilot_get_models` 的调用路径是什么？ 期望=['src/lib/api/copilot.ts', 'src-tauri/src/lib.rs']
    py top3=['src-tauri/src/commands/copilot.rs', 'src-tauri/src/proxy/providers/copilot_auth.rs', 'src/components/providers/forms/ClaudeFormFields.tsx']
    rs top3=['src-tauri/src/proxy/providers/copilot_auth.rs', 'src-tauri/src/commands/copilot.rs', 'src/lib/api/copilot.ts']
- Q56 [file_exact_match] 前端单元测试框架 vitest 的配置文件是哪个？ 期望=['vitest.config.ts']
    py top3=['README_DE.md', 'vitest.config.ts', 'tests/config/codexTemplates.test.ts']
    rs top3=['vitest.config.ts', 'tests/config/codexTemplates.test.ts', 'tests/config/appConfig.test.tsx']
- Q57 [file_exact_match] 记录版本发布变更历史的文件在哪里？ 期望=['CHANGELOG.md']
    py top3=['docs/guides/codex-unified-session-history-guide-en.md', 'docs/release-notes/v3.7.1-en.md', 'docs/release-notes/v3.6.1-en.md']
    rs top3=['CHANGELOG.md', 'docs/guides/codex-unified-session-history-guide-en.md', 'docs/release-notes/v3.6.0-en.md']
- Q60 [configuration_lookup] 英文界面语言包文件在哪里？ 期望=['src/i18n/locales/en.json']
    py top3=['src/i18n/locales/en.json']
    rs top3=[]
- Q62 [configuration_lookup] 集中定义 Provider 类型等全局常量的配置文件是哪个？ 期望=['src/config/constants.ts']
    py top3=['src/config/constants.ts', 'src-tauri/src/opencode_config.rs', 'src/config/hermesProviderPresets.ts']
    rs top3=['src-tauri/src/provider.rs', 'src-tauri/src/grok_config.rs', 'src/types.ts']
- Q70 [api_usage] `useSettings` 这个 hook 在哪个首次运行提示组件里被调用？ 期望=['src/components/FirstRunNoticeDialog.tsx']
    py top3=['src/hooks/useSettings.ts', 'tests/hooks/useSettingsForm.test.tsx', 'tests/hooks/useSettings.test.tsx']
    rs top3=['src/components/FirstRunNoticeDialog.tsx', 'src/hooks/useSettings.ts', 'tests/hooks/useSettingsForm.test.tsx']
- Q79 [semantic_feature] 跨 DAO 共享的用量聚合 SQL 片段辅助函数在哪里？ 期望=['src-tauri/src/services/sql_helpers.rs']
    py top3=['src-tauri/src/database/dao/usage_rollup.rs', 'src-tauri/src/services/usage_stats.rs', 'src/lib/query/queries.ts']
    rs top3=['src-tauri/src/services/sql_helpers.rs', 'src-tauri/src/services/usage_stats.rs', 'src/lib/query/queries.ts']
- Q94 [cross_language] Profile 配置档的增删改查在前端和后端的对应实现分别在哪里？ 期望=['src/lib/api/profiles.ts', 'src-tauri/src/commands/profile.rs']
    py top3=['src/lib/query/profiles.ts', 'src/lib/api/profiles.ts', 'src-tauri/src/database/dao/profiles.rs']
    rs top3=['src/lib/api/profiles.ts', 'src/lib/query/profiles.ts', 'src-tauri/src/database/dao/profiles.rs']
- Q99 [cross_language] 会话管理（`list_sessions`）的前后端对应文件是？ 期望=['src/lib/api/sessions.ts', 'src-tauri/src/commands/session_manager.rs']
    py top3=['src-tauri/src/commands/session_manager.rs', 'src/components/sessions/SessionManagerPage.tsx', 'src/lib/query/queries.ts']
    rs top3=['src/components/sessions/SessionManagerPage.tsx', 'src-tauri/src/commands/session_manager.rs', 'src/lib/query/queries.ts']

