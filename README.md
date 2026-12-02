# MCP GitHub 仓库全量抓取器

抓取以下三个目录的全部分页和详情页：

- <https://github.com/mcp>
- <https://mcp.so/servers>
- <https://www.pulsemcp.com/servers>

每个仓库生成以下格式的命令：

```bash
git clone https://github.com/microsoft/playwright-mcp microsoft_playwright-mcp
```

下载目录固定为 `developer_project`。

## 1. 环境准备

需要 Python 3.10 或更高版本、Git，以及约数十 GB 的磁盘空间（如果之后真的执行全部克隆命令）。

Windows PowerShell：

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python -m playwright install chromium
```

Linux/macOS：

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m playwright install chromium
```

## 2. 执行抓取

首先尝试无界面模式：

```bash
python mcp_repository_crawler.py
```

如果 PulseMCP 报告 Cloudflare 阻断，改为显示浏览器：

```bash
python mcp_repository_crawler.py --pulse-headed
```

浏览器若出现验证页面，完成验证后回到终端按 Enter。脚本随后会使用该浏览器会话读取 PulseMCP。

推荐在网络稳定的机器上运行：

```bash
python mcp_repository_crawler.py --pulse-headed --workers 20 --retries 5 --timeout 45
```

只抓某个来源：

```bash
python mcp_repository_crawler.py --sources github
python mcp_repository_crawler.py --sources mcpso
python mcp_repository_crawler.py --sources pulse --pulse-headed
```

## 3. 断点续跑

脚本默认把中间状态保存到 `mcp-crawl-state/`：

- `mcp_so_server_urls.txt`
- `mcp_so_details.jsonl`
- `pulsemcp_server_urls.txt`
- `pulsemcp_details.jsonl`

运行中可以按 `Ctrl+C` 停止。再次执行相同命令时，已经写入检查点的详情页会自动跳过。

不要删除 `mcp-crawl-state/`，除非希望从头重新抓取。

## 4. 输出文件

抓取完成后，`mcp-crawl-output/` 包含：

- `github-mcp-clone.txt`：GitHub MCP Registry 的命令；
- `mcp-so-clone.txt`：MCP.so 的命令；
- `pulsemcp-clone.txt`：PulseMCP 的命令；
- `all-mcp-clone-deduplicated.txt`：三个来源合并并去重后的命令；
- `repository-index.csv`：仓库、目录名、来源和完整命令；
- `clone_all.ps1`：Windows 批量下载脚本；
- `clone_all.sh`：Linux/macOS 批量下载脚本；
- `summary.json`：条目数、唯一仓库数、无仓库条目和失败请求统计。

## 5. 下载全部仓库

Windows：

```powershell
cd mcp-crawl-output
.\clone_all.ps1
```

Linux/macOS：

```bash
cd mcp-crawl-output
chmod +x clone_all.sh
./clone_all.sh
```

仓库会下载到 `mcp-crawl-output/repositories/`。已存在的目标目录会自动跳过，失败不会中断整个批次。

## 注意事项

- 网站条目数不等于唯一 GitHub 仓库数；脚本会跨站去重。
- 没有公开 GitHub 仓库的远程 MCP Server 不会生成克隆命令。
- 目录在抓取过程中可能更新，所以默认读取分页两遍，降低排序变动造成的遗漏。
- 执行数千次 `git clone` 会消耗大量带宽、磁盘空间并可能触发 GitHub 限流；建议先查看 `summary.json` 和合并清单的行数。
