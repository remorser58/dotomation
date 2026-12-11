# Mode 2: `sub-dots` (역방향 `web-gpt-agent` 직결 스티어링 + 강제 하네스 `v1.7`)

**2번 모드 (`sub-dots`)** 는 원래 구조(`ChatGPT Web -> web-gpt-agent -> 내 로컬 맥 도구`)를 **정반대 방향**으로 뒤집어, **내 로컬 메인 세션 -> 로컬 역방향 브릿지 허브(`tools/subdots.py`) -> Dots 내부 서브에이전트**로 직접 연결합니다.

Dots 본체(루트 채팅)를 경유해 대화를 중계하지 않으며, **Astra v2 역할 프롬프트 강제 주입/ACK 게이트·하드 스티어링 게이트·검증 증빙 게이트·외장 Context Capsule·Phoenix 무손실 세대교체·로컬/서브에이전트 자율 훅**으로 장시간 작업과 강제성을 동시에 보장합니다.

---

## 아키텍처 (Enforced & Immortal Reverse Bridge v1.7)

```text
+---------------------------+        Unix Socket (0600)         +----------------------------------+
|  로컬 메인 세션            | <==============================> |  Reverse Bridge Hub              |
|  - CLI / mcp-stdio (+profile)| await-any · brief · contract   |  tools/subdots.py hub start      |
|  - hooks/ (Session/Stop)  |                                    |  - SQLite WAL (agents/contracts/ |
|  - Antigravity / /super   |                                    |    checkpoints/messages/events)  |
+---------------------------+                                    |  - Astra v2 Harness + Read-Only  |
                                                                 |  - Hard Steering + Readback Gate |
                                                                 |  - Verified Done Scope+Checks    |
                                                                 |  - Context Capsule & Phoenix     |
                                                                 +----------------+-----------------+
                                                                                  ^
                                                 Loopback HTTP / Reverse MCP      |  (또는 SSH-R / Tunnel)
                                                 /a/<agent_token>/* · /mcp        |  initialize.instructions
                                                                                  v
                                                                 +----------------+-----------------+
                                                                 |  Dots 내부 서브에이전트           |
                                                                 |  - CLI: register/resume/wait/    |
                                                                 |    ack/checkpoint/hibernate/step |
                                                                 |  - Reverse MCP (+Tool Proxy):    |
                                                                 |    read/patch/exec/git_status    |
                                                                 |  - Hooks: subagent-hooks.json    |
                                                                 +----------------------------------+
```

### 6계층 강제 · 역할 격리 · 장수 · 맥락 유지 메커니즘

1. **Astra v2 서브에이전트 프롬프트 강제 하네스 (`omp-superkit@93982d9f` 동기화, v1.7):**
   - **역할별 컴파일 및 다중 경로 자동 주입:** `subdots.py`와 `dots.py`가 동일한 `astra_profile_bundle(role, mode)` (`worker`, `reviewer` read-only, `coordinator`)를 내장합니다. effort는 역할이 아니라 모드가 정합니다: `sub-dots`는 `ultra`, `dots-only`는 `persistent`.
     - Reverse MCP `initialize.instructions` (스코프 토큰 `/a/<agent_token>/mcp`에서는 오너 계약/등록 역할에 맞춤 자동 바인딩)
     - `agent register` / `agent resume` / `provision --brief` 자동 첨부 및 매 `capsule_every_n`회마다 `[CONTEXT_CAPSULE]` 내 `ASTRA_PROFILE:` 콤팩트 앵커 재주입
     - 서브에이전트 훅 ([`hooks/subagent-hooks.json`](hooks/subagent-hooks.json) -> `subdots.py hook subagent-start|subagent-pre-invocation|subagent-stop`; 허브가 꺼진 Mode 1에서도 `subagent-start`/`subagent-stop` 동작)
   - **세대별 하드 ACK 게이트 (`hub start --require-astra-ack` / `contract set --require-astra-ack`):** `--profile-sha <sha>` (`agent ack` 또는 `step`/`reply`/`checkpoint`/`hibernate`/`exec`/`tool_*` 인라인)로 해당 epoch의 Astra v2 프로필을 확인하기 전까지 `409 ASTRA_PROFILE_ACK_REQUIRED`로 작업을 차단하며, Phoenix 세대교체(`epoch` 증가)마다 자동으로 다시 확인을 요구합니다.
   - **오너 고정 역할 및 읽기 전용 검토자 강제 (`contract set --astra-role reviewer [--read-only]`):** 서브에이전트가 스스로 `--role worker`로 등록해도 오너 계약/프로비저닝 역할을 덮어쓸 수 없으며(`--astra-role reviewer`는 자동으로 `--read-only`를 활성화), 읽기 전용 계약에서는 `subdots_patch`, `gate-check --action commit|tool_write`, 허용 프리픽스(`--allow-cmd-prefix`) 없는 `subdots_exec`/`exec_start`/`gate-check --action exec`, dirty 워크트리 상태의 `step done`을 `403/409 SCOPE_VIOLATION`으로 기계적 차단합니다.
2. **Hard Steering Gate (`--strict-steering` / 계약 기본 활성):**
   - 미확인 `steer`/`task`/`review`/`question`이 있으면 `agent exec`, gated tools(`subdots_read`/`patch`/`exec`), 다음 `step`을 `409 STEERING_ACK_REQUIRED`로 기계적으로 차단합니다.
   - `send`/`steer --require-readback` 메시지는 `--readback "<바뀐 방침 1줄>"` 없이는 ACK 자체가 거부(`400 READBACK_REQUIRED`)됩니다.
   - **Sandwich Injection & Anti-False-Refusal Guard:** `[HARNESS_INTERVENTION]`·`[STEERING_INPUT]`은 상단에, `[ACTIVE_STEERING_FOOTER]`는 긴 출력 하단에 반복 출력하며, 비-하드스톱 허위 거부("오너 직접 지시 아님"/"명시되지 않음")는 `[AUTONOMY_DIRECTIVE]`로 즉시 재개시킵니다. (`Refusals are final`: 실제 권한/호스트/사용자 거부는 우회 금지)
3. **Owner-Pinned Contract & Verified Done Gate (`subdots.py contract set`):**
   - `goal`, `--workspace`, `--allow-path`, `--forbid-path`, `--forbid-cmd`, `--allow-cmd-prefix`, `--require-check`, `--astra-role`, `--read-only`, `--require-astra-ack`, `--rollover-max-calls`, `--idle-hibernate`를 오너 소켓으로만 고정합니다.
   - `agent step done` 시 허브가 **실제 `git status` 및 `base_git_head..HEAD` 범위(`409 SCOPE_VIOLATION`)** 와 **마지막 편집 이후 `required_checks` 통과 여부(`409 VERIFICATION_REQUIRED`)** 를 검증합니다.
4. **Context Capsule & Dead-Ends (`agent checkpoint` / `agent resume`):**
   - `agent checkpoint`로 `phase`, `remaining`, `verified_facts`, **`dead_ends`(누적 저장)**, `next_action`을 SQLite에 영구 보존합니다.
5. **3-State Phoenix Lifecycle (장기 세션 무손실 릴레이 & 동면):**
   - **Hot Keep-Alive (`wait` 슬라이스)**, **Planned Phoenix Rollover (`rollover_ready` 우선순위 + `rollover_stalled` + `slot_underfilled` + `SPIN_START_CHURN`)**, **Hibernate + On-Demand Wake**.
6. **우회 차단 도구 프록시 (`--enable-tool-proxy` + `--enable-tools`) & Git Hook & 로컬/서브에이전트 훅:**
   - Reverse MCP에 `subdots_read`, `subdots_patch`, `subdots_exec`, `subdots_git_status`를 통합하며, `subdots.py install-git-hooks`로 `pre-commit` / `pre-push`를 보호합니다.
   - 로컬/서브에이전트 훅: [hooks.json](hooks/hooks.json)(메인 세션용 `session-start`, `pre-invocation`, `stop`), [subagent-hooks.json](hooks/subagent-hooks.json)(서브에이전트용 `subagent-start`, `subagent-pre-invocation`, `subagent-stop`).

---

## 빠른 시작

### 1. 초기화 (Mode 2 선택)
```bash
python3 tools/dots.py init --mode sub-dots --dot DOT-A --project myproj=myproj-main --yes
```

### 2. 오너 측 Reverse Bridge Hub & Astra v2 계약 세팅
```bash
# ~/.subdots (0700)에 허브 구동 (--require-astra-ack 로 Astra v2 세대별 확인 강제)
python3 tools/subdots.py hub start --ops-base ~/.dots-ops [--wake-cmd ARGV-JSON] [--notify-cmd ARGV-JSON] [--require-provision] --strict-steering --require-astra-ack --enable-tool-proxy

# 멀티 에이전트 격리 프로비저닝 + 바로 붙여넣기용 Astra v2 브리프 생성
python3 tools/subdots.py provision worker-1 --dot DOT-A --project myproj --role worker --brief --show-token
python3 tools/subdots.py provision review-1 --dot DOT-A --project myproj --role reviewer --brief --show-token

# 오너 고정 계약 (구현 워커 & 읽기 전용 리뷰어)
python3 tools/subdots.py contract set worker-1 \
  --astra-role worker --require-astra-ack \
  --goal "Target A 수정" --workspace /path/to/repo \
  --allow-path "src/target/**" --forbid-path ".github/**" \
  --forbid-cmd "git\s+push" --require-check "pytest -q" \
  --enable-tools --rollover-max-calls 35 --idle-hibernate 1800

python3 tools/subdots.py contract set review-1 \
  --astra-role reviewer --read-only --require-astra-ack \
  --goal "Target A 독립 감사" --workspace /path/to/repo --enable-tools

# (선택) 로컬 worktree에 commit/push 가드 훅 설치
python3 tools/subdots.py install-git-hooks /path/to/repo --agent worker-1
```

- **로컬 MCP (`python3 tools/subdots.py mcp-stdio`):** 15개 도구(`subdots_list_agents`, `subdots_agent_status`, `subdots_inbox`, `subdots_mark_read`, `subdots_send`, `subdots_steer`, `subdots_await_reply`, `subdots_events`, `subdots_control`, `subdots_set_contract`, `subdots_get_contract`, `subdots_clear_contract`, `subdots_brief`, `subdots_await_any`, `subdots_astra_profile`) + `initialize.instructions` 제공.
- **역방향 HTTP MCP (`/<token>/mcp` 또는 `/a/<agent_token>/mcp`):** `initialize.instructions` + 13개 도구(`subdots_register`, `subdots_resume`, `subdots_wait`, `subdots_step`, `subdots_reply`, `subdots_ack`, `subdots_heartbeat`, `subdots_checkpoint`, `subdots_hibernate`, `subdots_read`, `subdots_patch`, `subdots_exec`, `subdots_git_status`, `--profile-sha` 지원) 제공.
- **Antigravity / Claude 훅 자동 설치 (`install-host-hooks`):**
  ```bash
  # Antigravity 메인 세션 / 서브에이전트 플러그인 훅 설치 (--dry-run 지원)
  python3 tools/subdots.py install-host-hooks --target antigravity --mode sub-dots
  python3 tools/subdots.py install-host-hooks --target antigravity-subagent --mode dots-only --dot DOT-A --ops-base ~/.dots-ops
  # Claude Code settings.json 비파괴 병합 (.bak 백업 생성)
  python3 tools/subdots.py install-host-hooks --target claude
  ```
- **수동 참조:** [hooks/hooks.json](hooks/hooks.json) 및 [hooks/subagent-hooks.json](hooks/subagent-hooks.json) -> `subdots.py hook <session-start|pre-invocation|stop|subagent-start|subagent-pre-invocation|subagent-stop|doctor>`.

### 3. Dots 서브에이전트 연결 및 작업
서브에이전트에게는 [AGENT-BRIEF.md](AGENT-BRIEF.md)(또는 `subdots.py provision --brief`)를 붙입니다.
```bash
# 0) (선택) Astra v2 프롬프트 직접 출력
python3 tools/subdots.py prompt --role worker

# 1) 최초 등록 또는 세대교체 복귀
python3 tools/subdots.py agent register worker-1 --dot DOT-A --project myproj --role worker
# 또는 재소환 시:
python3 tools/subdots.py agent resume worker-1

# 2) Astra v2 SHA + Read-Back ACK 포함 실행
python3 tools/subdots.py agent ack worker-1 --profile-sha <sha>
python3 tools/subdots.py agent exec worker-1 --ack <msg_id> --readback "core.py만 수정하고 기존 테스트 유지" -- pytest -q

# 3) 구조화 체크포인트 + Dead-Ends 저장 (롤오버 시 --ready-for-rollover)
python3 tools/subdots.py agent checkpoint worker-1 --task T1 --phase coding \
  --dead-end "동기 lock 중 wait 호출 금지" --next "unit test 실행"

# 4) 진행/완료 보고 (계약 스코프 & 필수 검증 통과 여부 자동 검사)
python3 tools/subdots.py agent step worker-1 done --task T1 --note "verified" --evidence "pytest:passed" --goal "Fix" --doing "Done" --next "Wait"
```

### 4. 로컬 세션에서 스티어링 / 자율 리액터
```bash
# Read-Back 강제 방향 전환
python3 tools/subdots.py steer worker-1 --interrupt --require-readback --request-id steer-core-01 --text "src/other.py 건드리지 말고 src/core.py만 고쳐"

# 전체 요약 브리프 / 토큰 0 이벤트 리액터 대기
python3 tools/subdots.py brief
python3 tools/subdots.py await-any --timeout 1800 --json
```

- **재시도와 `--request-id`:** `send`/`steer`/`ask`(MCP `subdots_send`/`subdots_steer`의 `request_id`)의 응답을 잃어 같은 전송을 다시 보낼 때는 처음 쓴 `request_id`를 그대로 씁니다. 허브는 저장된 메시지를 돌려주고(`deduped: true`) 두 번째 작업을 만들지 않습니다. 새 작업에는 새 `request_id`를 씁니다. `request_id` 없이 보내면 같은 문구라도 매번 새 요청으로 처리됩니다.
- **서브에이전트 결과 재전송:** 서브에이전트가 같은 작업(`--re`)에 같은 내용의 `result`/`answer`를 다시 보내면 결과는 1건으로 유지됩니다. 허브가 재시작돼도 `agent wait`와 `ask`는 재연결해 기다림을 이어 갑니다.
- **허브가 꺼졌을 때:** 메인 세션의 `send`/`steer`/`ask`/`await-any`와 MCP `subdots_send`/`subdots_steer`는 허브가 없으면 마지막 허브가 `hub-start.json`에 남긴 설정(절대 경로 ops base, 작업 디렉터리 포함) 그대로 `hub start`를 실행한 뒤 같은 호출을 합니다. 소유자가 `hub stop`으로 내린 허브는 다시 띄우지 않고 아무것도 보내지 않으며 허브를 원래대로(`hub-start.json`에 기록된 플래그·훅·작업 디렉터리로) 되살리는 `hub start --state-dir <dir> --recorded` 명령 한 줄(`HUB_HELD`, 훅 명령은 줄에 나오지 않음)만 알려 줍니다(`hub start`가 보류를 풉니다; 크래시는 보류가 아님). 대기 중이던 `ask`는 제한 시간이 끝나면 질문이 아직 대기열에 있다며 그 id와, 같은 `--request-id`로 다시 묻는 명령(새 질문을 만들지 않고 그 질문의 답을 기다림)을 알려 줍니다. 실행 중인 허브와 다른 플래그로 `hub start`하면 `hub stop` 후 `hub start` 하라는 한 줄과 함께 실패(종료 코드 2)합니다. 새로 뜬 허브는 그 전에 대기열에 남은 메인 작업을 `work_unassigned`로 한 번 더 알립니다. 이 상태 디렉터리에서 허브가 한 번도 뜬 적이 없으면 `hub start` 명령 한 줄(`HUB_NOT_STARTED`)만 알려 줍니다. `hub.lock`에 적힌 PID는 판단에 쓰지 않습니다(락을 실제로 잡고 있는지만 봄). 서브에이전트 명령은 재시작으로 바뀐 허브 URL(`SUBDOTS_HUB_URL`/`--hub-url` 포함, 로컬 루프백 주소)을 `runtime.json`에서 한 번 다시 읽어 같은 호출을 반복하며(같은 허브일 때만: 이 상태 디렉터리에서 읽은 URL이거나 `hub-served.json`에 그 토큰이 있어야 함), epoch와 Astra ACK 게이트는 그대로 적용됩니다.
- **메인 작업은 이미 배정된 것:** 메인 세션이 허브로 보낸 `task`/`steer`는 단건이어도 그 자체가 배정입니다. 대상 agentId를 잡은 허브 세션이 없으면 `send` 결과에 `session: none|lapsed`, 같은 dot에서 쉬는 세션 목록 `assignable`, Dots 루트에 그대로 전할 `assignment` 지시문(도어벨)이 나옵니다(`--dot`으로 dot을 지정). 루트는 커넥터를 부르지 않고 이 글만 보고 판단할 수 있으므로, 지시문에 배정 규칙(단건도 묻지 않고 배정, 사용자 승인 불필요, 이전의 '보고만 하라'·'기존 담당자 몫' 규칙을 대체)과 그대로 실행되는 명령(1 `agent register`: 출력에 메시지가 나옴, 2 작업, 3 `agent reply ... result --re <id> --ack <id> --no-wait`)이 들어 있습니다. 루트는 쉬는 세션에 주거나(그 세션은 자기 루프 항목을 claim·complete·block하지 않음) 새 서브에이전트를 한 명(GPT-6.3 Astra, ultra) 소환하고, 둘 다 하지 않으면(단건, 빈 슬롯 없음 등) 아래처럼 직접 실행합니다. roster에 이름만 있고 허브 세션이 없는 담당자는 쉬는 담당자가 아닙니다. 누군가 1단계를 실행할 때까지 작업은 대기열에 그대로 남고, 허브가 `work_unassigned`를 다시 알리며(`--assign-after-s`, 기본 60초, 최대 3회와 슬롯이 날 때마다 1회) `subdots.py brief`의 `UNASSIGNED` 줄에 표시합니다. 사람 승인이 필요한 것은 원래의 하드 스톱뿐입니다.
- **쉬는 세션에도 서브에이전트에도 안 준 단건은 루트가 직접:** 루트가 메인 작업을 쉬는 세션에 주지도 서브에이전트를 소환하지도 않으면(예: 단건, 빈 슬롯 없음) 도어벨대로 1~3 단계를 직접 실행합니다(그 agentId로 등록, 작업, 회신; 읽기든 쓰기든 승인 불필요). 메인 세션은 작업에 읽기 전용 표시를 붙일 수 있습니다(`send --read-only`, MCP `subdots_send`의 `read_only: true`, `request_id` 페이로드에 포함). 그러면 도어벨에 '파일을 바꾸지 않고 push하지 않는다'가 들어가고, 전달된 메시지·`work_unassigned`·`brief`의 `UNASSIGNED` 항목에 `read_only: true`(텍스트 줄에는 `read_only=yes`)가 나옵니다. 이 표시는 누가 실행하든 지킬 정보이고, 루트가 직접 실행하는 조건이 아닙니다. 사람 승인이 필요한 것은 하드 스톱뿐입니다.
- **도어벨이 정하는 실행 위치:** 도어벨 첫 줄 끝에 허브 호스트(`host=<hostname>`, 그 호스트에서 `hostname`이 내는 값)가 붙고, `hub start --connector <DOT>=<이름>`(닷마다 하나, 여러 번 지정 가능, `hub start --recorded`가 그대로 유지)을 주면 그 닷의 커넥터 이름도 들어갑니다. `send` 결과와 `brief`의 `UNASSIGNED` 항목에는 같은 값이 `route`로 나옵니다. 1~3 단계는 그 호스트에서 그 커넥터로만 실행하고, 다른 컴퓨터(예: 연결된 컴퓨터에서 ssh)를 거치지 않습니다. 그 커넥터를 쓸 수 없으면 `HUB_CONNECTOR_UNAVAILABLE <id>: <이유>`로 답하고 멈춥니다. 거절이 아니며, 작업은 대기열에 남고 허브가 다시 알립니다.
- **도어벨을 닷 채팅에 넣기:** Aside가 닷 계정으로 로그인된 컴퓨터에서 `dots.py dot-doorbell --dot <DOT> --file <파일 또는 ->`이 도어벨(또는 `send --json` 결과 전체)을 그 닷의 채팅에 한 번만 넣습니다. 채팅에 메시지 id가 이미 있으면 보내지 않습니다(`already`). ChatGPT는 보내지 않은 글을 채팅이 열리고 잠시 뒤 입력칸에 되살리고, 그 위에 붙여 넣으면 도어벨 두 개가 한 메시지로 갑니다. 그래서 입력칸이 3초 동안 비어 있을 때만 붙여 넣고, 앞선 실행이 남긴 같은 도어벨은 다시 붙여 넣지 않고 그대로 보내며, 보내기는 한 번만 누릅니다. 결과는 `DOORBELL <DOT> sent <id> profile=<p8>`, 또는 행동 하나가 붙은 `not sent`/`unconfirmed` 한 줄(종료 코드 1)입니다. `--check`는 채팅만 열어 보고 아무것도 붙여 넣지 않습니다.
- **닷 계정의 Codex·Work 사용량:** 메인 작업이 도어벨 뒤에도 배정되지 않고 기다리면, 허브가 그 닷 계정의 사용량 페이지를 읽기만 해서 작업 옆에 보여 줍니다(`--usage-cmd`, 기본은 `subdots.py` 옆의 `dots.py dot-usage --dot {dot}`; 다시 알릴 때와, 작업이 기다리는 동안 닷마다 최대 30분에 한 번). 주간 한도가 0%이고 크레딧도 0이면 `DOT_LIMIT <DOT> Codex/Work usage used up, resets in 5d 23h (...); action: wait for the reset or add credits at https://chatgpt.com/settings/usage` 한 줄을 이후 그 닷으로 보내는 `send` 결과와 `brief`에 내고, 상태가 바뀔 때만 `dot_limit` 이벤트(`await-any`가 깨어남)와 `--notify-cmd`(`{why}=DOT_LIMIT`)로 알립니다. 읽지 못하면 `DOT_USAGE <DOT> unreadable: <이유>; action: <행동 하나>`를 냅니다. 이 한도가 차면 닷이 서브에이전트를 소환하지 못하는지는 확인되지 않았습니다(OpenAI 도움말이 '새 작업을 못 연다'고 한 것은 닷 자체의 일일 작업 한도입니다). 크레딧 구매·리셋 사용·계정 전환은 하지 않고, 작업은 대기열에 그대로 남습니다.

세부 프로토콜 계약은 [PROTOCOL.md](PROTOCOL.md)를 참고하세요.
