# ChatGPT Sync

ChatGPT Sync is a small command-line utility that incrementally archives chats from a ChatGPT account or workspace. It saves the conversation JSON, renders Markdown and a searchable offline HTML viewer, and downloads available attachments. It can also reconstruct Canvas versions from edits present in the conversation data.

## Disclaimer

This software is provided for personal archival and educational use only and is not affiliated with, endorsed by, or sponsored by OpenAI. You are solely responsible for reviewing and complying with all applicable terms of service, laws, and organizational policies before using it.

Online sync uses ChatGPT’s undocumented web endpoints and a browser session token. OpenAI’s consumer terms prohibit programmatic extraction, and its business agreement restricts extraction. Use online sync only when your applicable terms and workspace policies permit it. The authors and contributors accept no responsibility or liability for misuse, account restrictions, service changes, data loss, or any violation of terms of service arising from use of this software. If you do not agree with these terms, do not use this software.

For eligible accounts, OpenAI provides an official export through Settings → Data Controls → Export Data. Business and Enterprise users can ask their workspace owner about data access. This utility works with its own archive layout. [Consumer terms](https://openai.com/policies/terms-of-use/) · [Business agreement](https://openai.com/policies/services-agreement/) · [Official export instructions](https://help.openai.com/en/articles/7260999-exporting-your-chatgpt-history-and-data)

## Install

Download or clone the repository. Use a supported Node.js release, at least 22.12. npm is needed to install the offline viewer libraries.

For manual use on a Unix-like system, run these commands from the repository directory. The viewer can render plain text while its libraries are unavailable.

```bash
./chatgpt-sync --help
./chatgpt-sync setup-viewer
```

On Linux with a running systemd user manager, `bash install.sh` also installs the viewer libraries, a periodic sync timer, and a watcher for the archive’s URL list. Choose `--in-place` to run from the repository or `--home` to copy the CLI and its viewer dependency files to `~/.chatgpt-sync`. The timer first runs after 22–26 hours and schedules subsequent runs with the same range. Editing the URL list can trigger an earlier run. The timer and watcher run while your user manager is active.

The installer checks whether systemd lingering is enabled. If needed, it asks before enabling lingering so your user manager can start at boot and keep running after logout. Non-interactive installs print the command to enable it later. [systemd loginctl documentation](https://www.freedesktop.org/software/systemd/man/latest/loginctl.html)

Use `./chatgpt-sync` from the repository for manual use, or follow the installer’s printed instructions to add the launcher to your `PATH`. The examples below assume it is on your `PATH`.

## Connect an account and run a sync

1. Switch to the account or workspace you intend to archive in ChatGPT. Open your browser’s developer tools, select **Network**, then reload ChatGPT.
2. Select a request to `chatgpt.com/backend-api`. In its request headers, copy the full `Authorization` value into the `chatgpt-sync set-token` prompt. The command accepts either the full bearer value or the token alone.
3. For an explicit workspace, copy the `chatgpt-account-id` header from the same request into `chatgpt-sync set-workspace-id`. A blank workspace ID uses the account claim from the token when available, or the session’s default account.
4. Run a small sync, then open `~/chatgpt-archive/index.html` in your browser and check that the titles match the intended account.

```bash
chatgpt-sync --max 3
chatgpt-sync
```

Keep your session token, configuration, and archive private. Settings are saved in `~/.config/chatgpt-sync/env` with owner-only permissions. A newly created archive root is private to your user. For an existing archive or a directory you supply, check its permissions and keep it outside the repository. A standalone HTML export contains conversation text and can contain attachments. Review it before sharing.

Sync is intentionally conservative. Requests use a 6-second base delay with jitter by default, occasional longer pauses, randomized order within priority tiers, and adaptive backoff on rate limits or server errors. The crawler keeps a durable index in `.meta/index.json` with each conversation’s ID, modification timestamp, last successful crawl and verification timestamps, latest message ID, content hash, attachment state, and synchronization status. A persistent queue tracks pending, failed, and partially synchronized chats plus integrity and reconciliation work. Progress is saved after each state transition, so an interrupted run resumes where it stopped.

Incremental runs scan the update-ordered conversation list back to a synchronization watermark minus an adaptive lookback window (3 days by default). The lookback doubles, up to 90 days, when randomized integrity checks or reconciliation find an unexpected modification outside the recent window. `--full` scans the entire list for that run; conversation content is still fetched only when metadata, state, or verification requires it. Each run verifies a randomized sample of previously synced chats, and a comprehensive reconciliation pass runs about monthly (30 days by default). The watermark advances only after the relevant update window has been processed without pending failures.

If authentication fails or the service presents a recognized security challenge or sign-in page, crawling pauses. The CLI writes `.meta/NEEDS_TOKEN` on authentication or session failures. Repeated rate limits pause with exit code 3.

Other unexpected HTML or XML responses get one retry. If the retry still fails, sync continues with available chats, keeps unfinished work queued, and reports the incomplete run with a warning and exit code 1. Incomplete listings are scanned again on the next run. Recoverable per-chat failures use exponential backoff, and chats with unfinished attachments stay in a `partial` state and resume without refetching conversation content.

The conversation list metadata is the only change feed. If the service omits updates or reports stale timestamps, incremental sync cannot detect the change immediately; randomized integrity checks and periodic reconciliation catch it later. Undocumented endpoints can change, older attachments can become unavailable, and some Canvas edits cannot be reconstructed. The saved JSON keeps the data returned for each chat.

## Configure

| Command | Setting |
|---|---|
| `chatgpt-sync set-archive-dir` | Archive location. Blank selects `~/chatgpt-archive`. Existing chats stay in their original directory. |
| `chatgpt-sync set-workspace-id` | Workspace UUID. Blank enables auto-detection. |
| `chatgpt-sync set-throttle` | Base delay between requests in milliseconds, before jitter. Blank restores 6000. |
| `chatgpt-sync set-proxy` | HTTP(S) proxy URL, for example `http://proxy.example.com:8080`. Blank uses `HTTP_PROXY` and `HTTPS_PROXY`. Enter `off` for direct connections. `NO_PROXY` can exclude hosts. |

For a manual run, the environment variables `CHATGPT_ARCHIVE_DIR`, `CHATGPT_ACCOUNT_ID`, `CHATGPT_THROTTLE_MS`, `CHATGPT_PROXY`, and `CHATGPT_BEARER_TOKEN` override their saved settings. Advanced sync tuning is available through `CHATGPT_LOOKBACK_HOURS` (72), `CHATGPT_INTEGRITY_DAYS` (30), `CHATGPT_INTEGRITY_SAMPLES` (2), and `CHATGPT_RECONCILE_DAYS` (30). Use a separate archive path when syncing a different account. To supply a one-time token in Bash without putting it in shell history, use a subshell.

```bash
(
  export CHATGPT_ARCHIVE_DIR="$HOME/chatgpt-archive-personal"
  read -r -p 'Workspace UUID (blank for auto-detection): ' CHATGPT_ACCOUNT_ID
  read -r -s -p 'Bearer token: ' CHATGPT_BEARER_TOKEN
  printf '\n'
  export CHATGPT_ACCOUNT_ID CHATGPT_BEARER_TOKEN
  chatgpt-sync --max 3
)
```

Sync has built-in proxy support on Node 24.14+ in the 24.x line and on Node 26. On Node 22, optionally install the proxy adapter with `npm install --ignore-scripts --prefix "$HOME/.config/chatgpt-sync" undici@6`. [Node.js proxy documentation](https://nodejs.org/download/release/v24.22.1/docs/api/http.html#httpsetglobalproxyfromenvproxyenv) · [Undici proxy documentation](https://github.com/nodejs/undici/blob/main/docs/docs/api/EnvHttpProxyAgent.md)

## Work with the archive

Add one chat URL or conversation ID per line to `urls.txt`, or paste a Firefox Sidebery Markdown tab tree into the file with its indentation intact.

```markdown
- [Research](moz-extension://example/sidebery/group.html)
  - [Reading notes](https://chatgpt.com/c/00000000-0000-4000-8000-000000000001)
    - [Follow-up](https://chatgpt.com/c/00000000-0000-4000-8000-000000000002)
```

Sidebery groups and ChatGPT tabs with children provide folder names under `selected/`. Other tabs are ignored. The first occurrence of a conversation determines its folder, and each conversation has a single archive copy. Unlisted chats live under `dump/`. The offline viewer shows folder paths and lets you filter by folder, including its subfolders.

Run `chatgpt-sync reconcile` to apply folder changes to existing chats offline. If you installed the watcher, editing the list also starts a sync that applies local moves before contacting ChatGPT.

| Command | What it does |
|---|---|
| `chatgpt-sync --full` | Scan the whole chat list for new or changed chats, ignoring the incremental lookback window. |
| `chatgpt-sync --no-files` | Save chats without downloading attachments. Unchanged chats are skipped on subsequent syncs. |
| `chatgpt-sync --max N` | Process at most `N` queued conversations this run; remaining work stays pending. |
| `chatgpt-sync rebuild` | Re-render pages and canvases from the local conversation JSON. |
| `chatgpt-sync standalone <chat ID or URL> [output.html]` | Export a single chat with viewer assets and supported images smaller than 8 MB embedded. Other attachments stay in the archive. |
| `chatgpt-sync setup-viewer` | Install or refresh the pinned viewer libraries using npm. |
| `systemctl --user start chatgpt-sync.service` | Run an installed background sync immediately. |
| `journalctl --user -u chatgpt-sync.service -f` | Follow background sync logs, which can include chat titles and IDs. |

Open the archive index directly in a modern browser. Remote media is blocked in the viewer. HTML previews run archived code in a sandbox when you choose **Preview**. Only open previews or downloaded files you trust. Back up the entire archive, including `.meta/`, to keep the sync state, raw conversations, and attachments together.

When upgrading an existing archive, run `chatgpt-sync setup-viewer` and `chatgpt-sync rebuild` to update its viewer libraries and pages.

## Development

There is no build step. Run `node --check chatgpt-sync.mjs`, `sh -n chatgpt-sync`, `bash -n install.sh`, and `npm test` for syntax checks and integration tests. The tests run the CLI against a loopback API fixture with temporary archives and zero throttle. To verify the viewer dependencies, run `npm ci --ignore-scripts --omit=optional` and `npm audit --omit=optional`. Use a separate `CHATGPT_ARCHIVE_DIR` for development. `CHATGPT_BASE` can point at an HTTPS test server or a loopback HTTP fixture. Use fictional credentials with test servers.

ChatGPT Sync is available under the [MIT License](LICENSE). The web endpoint references came from [export-chatgpt](https://github.com/brianjlacy/export-chatgpt), and the Canvas replay approach was informed by [ChatGPT Exporter’s Canvas implementation](https://github.com/pionxzh/chatgpt-exporter/pull/424). The offline viewer uses Marked, DOMPurify, highlight.js, and KaTeX, with their license notices saved alongside the installed assets.
