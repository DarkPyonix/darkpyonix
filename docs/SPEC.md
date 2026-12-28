# SPEC

DarkPyonix 커널 스택의 요구사항과 수용 기준입니다. 근거는 [INTENT.md](INTENT.md)에 있고, 와이어 형식은 [PROTOCOL.md](PROTOCOL.md), 파일 형식은 [FORMAT.md](FORMAT.md), HTTP API는 [api/manager.openapi.yaml](api/manager.openapi.yaml)과 [api/hub.openapi.yaml](api/hub.openapi.yaml)입니다. OpenAPI 파일은 이 SPEC의 일부입니다.

- 상태: `Draft`(합의 전), `Agreed`(구현 가능), `Done`(수용 기준 통과)
- ID는 다시 쓰지 않습니다. 폐기하면 `Withdrawn`으로 남깁니다.
- 테스트 이름은 ID를 따릅니다. 예: `test_fr_k3_second_kernel_for_same_file_is_refused`
- 2025년 명세는 [설계초안/SPEC-2025.md](설계초안/SPEC-2025.md)에 보존합니다. 이 문서와 다르면 이 문서가 기준입니다.

## 1. 용어

| 용어 | 정의 |
|---|---|
| 노트북 파일 | `# %%` 셀 표식을 쓰는 `.py` 또는 `.pynb` 파일(FORMAT) |
| 커널 | 노트북 파일 하나에 묶인 실행 프로세스 |
| 커널 ID | 정규화 경로에서 만든 식별자 `k_<20 hex>`(PROTOCOL §2.6) |
| 실행(run) | 실행 요청 하나. 파일 전체 또는 셀 몇 개 |
| 실행 기록 | 커널 세션 하나의 실행을 모두 담은 nbformat 4 노트북 파일(`__runs__/…/<session_id>.ipynb`) |
| 매니저 | 커널을 발견·실행하고 HTTP API를 내는 프로세스. 임시/전용 모드 |
| 런타임 홈 | `DARKPYONIX_HOME`, 기본 `~/.darkpyonix` |
| 호스팅 노트북 | 허브(`api.darkpyonix.dev`)에 보관한 노트북. 판(version)의 묶음이고, 판은 노트북 파일 하나와 선택적인 실행 기록 하나입니다(FR-H14) |
| 프런트(메인 페이지) | 루트 `darkpyonix.dev/`의 정적 웹 앱(랜딩 + ash). darkpyonix-ash가 빌드하고 조직 GitHub Pages가 냅니다. API를 부를 뿐 서버 코드가 없습니다(FR-H12) |

## 2. 커널 (K)

### FR-K1 설치 없이 어떤 인터프리터로도 실행 — `Done`
매니저는 사용자가 고른 인터프리터에, 패키지 소스를 `darkpyonix`라는 이름으로 불러오는 부트스트랩(`-c`)으로 커널을 띄웁니다. 실행하는 모듈은 `darkpyonix.__main__`이라 설치된 환경에서는 `python -m darkpyonix --file <경로>`와 같습니다. 그 인터프리터에 DarkPyonix가 설치되어 있지 않아도 됩니다.
- 수용 기준: DarkPyonix가 설치되지 않은 가상환경의 인터프리터로 커널을 띄우고 셀을 실행할 수 있습니다. 사용자 코드의 `import darkpyonix`가 성공합니다.
- 테스트: `test_fr_k1_kernel_runs_from_uninstalled_interpreter`, `test_fr_k1_kernel_from_uninstalled_venv_runs_a_cell`(인터프리터마다 `.scratch/` 아래에 `--without-pip` 가상환경을 만들고, 그 인터프리터로 띄운 커널의 셀에서 `import darkpyonix`가 커널 소스 루트에서 불러와지고 `sys.prefix`가 그 가상환경임을 확인)
- 소스 체크아웃의 폴더 이름은 `kernel`이라 부트스트랩이 경로로 불러오므로, 커널은 시작할 때 `<DARKPYONIX_HOME>/src/<체크아웃 해시>/darkpyonix`(심볼릭 링크, 링크가 안 되는 곳에서는 복사)를 만들고 그 부모 디렉터리를 `sys.path`와 `PYTHONPATH` 끝에 붙입니다. 사용자 코드가 띄우는 `multiprocessing` spawn 자식이나 하위 프로세스에서도 `import darkpyonix`가 됩니다(#65). 체크아웃 안에는 아무것도 만들지 않습니다. 폴더 이름이 이미 `darkpyonix`이면(설치본, Rust 런처가 푼 소스) 아무것도 만들지 않습니다.
- 테스트: `test_fr_k1_spawn_child_from_source_checkout_kernel_can_import_darkpyonix`(인터프리터마다, 셀에서 spawn 자식을 띄워 자식의 `import darkpyonix` 결과를 돌려받음)

### FR-K2 파일에 묶인 커널 ID — `Done`
커널 ID는 PROTOCOL §2.6의 규칙으로 만듭니다.
- 수용 기준: 같은 파일의 절대 경로, 상대 경로, 심볼릭 링크가 같은 ID를 냅니다. 다른 파일은 다른 ID를 냅니다.
- 테스트: `test_fr_k2_kernel_id_is_stable_across_path_spellings`, Rust `fr_m2_kernel_id_matches_python`(`darkpyonix/manager/crates/dpx-kernel/tests/discovery_launch.rs`, 매니저의 ID가 파이썬과 같음), `test_fr_k2_cli_kernel_id_matches_the_kernel_rule`(`darkpyonix/manager/crates/darkpyonix/src/discovery.rs`, CLI의 ID도 같은 규칙. Windows에서 `\\?\` 없이 소문자로)

### FR-K3 파일당 커널 하나 — `Done`
커널은 시작할 때 `locks/<kernel_id>.lock`에 OS 배타 잠금(POSIX `fcntl.flock`, Windows `msvcrt.locking`)을 겁니다. 잠그지 못하면 종료 코드 3으로 끝나고, 표준 오류에 이미 떠 있는 커널의 announce 본문을 씁니다.
- 수용 기준: 같은 파일로 커널을 두 번 띄우면 두 번째가 코드 3으로 끝나고 첫 번째는 영향받지 않습니다. 첫 번째를 `kill -9`로 죽인 뒤에는 새 커널이 바로 뜹니다.
- 테스트: `test_fr_k3_second_kernel_for_same_file_is_refused`, `test_fr_k3_lock_is_released_when_kernel_dies`

### FR-K4 매니저 독립 수명 — `Done`
커널은 분리된 세션(POSIX `start_new_session`, Windows `DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP`)으로 시작하고, 표준 입력은 닫고, 진단 출력은 `kernels/<kernel_id>.log`로 보냅니다.
- 수용 기준: 실행 중인 셀이 있는 상태에서 커널을 띄운 매니저를 `SIGKILL`로 죽여도 셀은 끝까지 실행되고, 새 매니저가 그 실행의 결과를 읽을 수 있습니다.
- 테스트: `test_fr_k4_kernel_survives_manager_kill`, `test_fr_k4_kernel_survives_launcher_exit`

### FR-K5 사용자 코드는 메인 스레드 — `Done`
셀 코드는 커널 프로세스의 메인 스레드에서 실행합니다(INTENT D12).
- 수용 기준: 셀 안에서 `threading.current_thread() is threading.main_thread()`가 `True`이고, `signal.signal`을 호출할 수 있습니다.
- 테스트: `test_fr_k5_cells_run_on_main_thread`

### FR-K6 네임스페이스 조회 — `Done`
`namespace` 요청은 사용자 변수의 이름, 타입, 요약을 PROTOCOL §3.6 형식으로 돌려줍니다.
- 수용 기준: 대기 중에는 `repr`가 채워지고, 실행 중에는 `name`과 `type`만 채워집니다. 실행 중에 조회해도 사용자 객체의 `__repr__`가 호출되지 않습니다.
- 테스트: `test_fr_k6_namespace_lists_user_variables`, `test_fr_k6_namespace_does_not_call_repr_while_busy`

### FR-K7 재시작 — `Done`
`restart`(soft)는 네임스페이스를 비우고 실행 횟수를 0으로 돌립니다. `restart hard`는 같은 인터프리터와 인자로 프로세스를 다시 실행합니다(커널 ID 유지).
- 수용 기준: soft 재시작 뒤 이전 변수가 없습니다. hard 재시작 뒤 커널 ID가 같고 `pid`나 시작 시각이 바뀝니다.
- 테스트: `test_fr_k7_soft_restart_clears_namespace`, `test_fr_k7_hard_restart_stops_loop_and_sets_flag`(실행기 쪽), `test_fr_k7_hard_restart_keeps_kernel_id`(실제 커널 프로세스: 같은 커널 ID, 같은 인터프리터와 경로로 다시 announce하고 `started_at`이 늦어지며 이전 변수가 없음. POSIX에서는 `os.execv`라 `pid`는 그대로입니다), `test_fr_k7_hard_restart_keeps_kernel_id_on_windows`(Windows 전용, 공백이 든 경로. MSVC `_wexecv`는 인자를 따옴표로 묶지 않으므로 커널이 인자마다 따옴표를 붙여 다시 실행함)

### FR-K8 종료 — `Done`
`shutdown`은 실행 중인 셀을 인터럽트하고, 실행 기록을 마저 쓰고, `bye`를 보내고, 코드 0으로 끝납니다.
- 수용 기준: 종료 뒤 잠금이 남지 않고 실행 기록의 상태는 `interrupted`입니다.
- 상태 메모 (2026-10-05): 등록 파일이 없으므로(FR-D2) "종료 뒤 등록 파일 없음"은 "`kernels/` 아래에 `.json`이 없음"으로 바뀌었고, 테스트는 그것만 확인합니다.
- 테스트: `test_fr_k8_shutdown_interrupts_running_cell_and_finishes_run`(실행기 쪽), `test_fr_k8_shutdown_is_graceful`(실제 커널 프로세스: 셀이 도는 중에 `shutdown`을 보내면 `bye` 데이터그램, 종료 코드 0, `kernels/` 아래에 `.json` 없음, 잠금을 곧바로 다시 잡을 수 있음, 실행 기록 `interrupted`). "잠금이 남지 않음"은 OS 잠금이 풀린다는 뜻이고, 잠금 파일 자체는 지우지 않습니다(지우면 `flock`과 경합이 생깁니다).

### FR-K9 넘겨받은 스트림 — `Done` (사용자 결정 2026-10-03, 구현됨 #47, POSIX `fd`와 Windows `share`, Windows 종단 시험 통과: CI 실행 42115113942)
커널은 매니저가 `adopt`로 넘긴 연결(PROTOCOL §3.7)에 직접 응답합니다. `events`는 SSE, `ws`는 2025 WebSocket 동기화(PROTOCOL §5), `wait`는 실행 대기 응답입니다. 커널은 넘겨받은 요청 바이트를 소켓에서 읽은 것처럼 다루고, 인증하거나 토큰을 검사하지 않습니다. 능력 집합(`label.capabilities`, FR-A3)은 보낼 내용을 거르는 데만 씁니다. `history`가 없으면 출력과 실행 기록을 보내지 않습니다. `read`가 없으면 셀 소스를 비워 보냅니다. `edit`이 없으면 WebSocket 편집 메시지(`start_typing`)를 받지 않습니다. `streams.close {share_id}`가 오면 그 공유로 넘겨받은 스트림을 모두 닫습니다. `since`나 `Last-Event-ID`가 없는 `events` 스트림은 커널이 `adopt`에 답한 뒤에 생긴 이벤트를 하나도 빠짐없이 받습니다. 시작 위치는 커널이 스트림을 등록하는 `adopt` 처리 때 정해지며, 응답 머리를 쓴 시각과는 상관없습니다(#188).
- 수용 기준(사용 가능한 모든 인터프리터, NFR-K1):
  - `adopt` 응답을 받자마자 일으킨 이벤트가, 응답 머리를 읽기 전이라도 그 SSE 스트림에 옵니다.
  - POSIX에서 `SCM_RIGHTS`로 넘긴 SSE 연결에 커널이 `200 text/event-stream`과 이벤트를 쓰고, 넘긴 매니저를 `SIGKILL`로 죽인 뒤에도 같은 연결로 이벤트가 계속 옵니다.
  - Windows에서 `socket.share` 형식의 바이트로 넘긴 연결이 같은 결과를 냅니다.
  - 넘겨받은 요청에 틀린 토큰이 들어 있어도 커널은 라벨대로 응답합니다(토큰을 보지 않음).
  - `history`가 없는 라벨(`["read"]`)의 SSE에는 `output` 이벤트가 없습니다.
  - `streams.close`가 그 `share_id`의 스트림만 닫고, 다른 스트림은 그대로입니다.
- 테스트: `test_fr_k9_adopted_sse_survives_manager_kill`, `test_fr_k9_kernel_ignores_tokens_in_adopted_request`, `test_fr_k9_label_without_history_filters_outputs`, `test_fr_k9_label_without_read_blanks_cell_source_on_sse`(`doc.cell.*`, `doc.reloaded`, `doc.conflict`의 셀 소스를 비움), `test_fr_k9_sse_gets_events_emitted_right_after_adopt`, `test_fr_k9_streams_close_closes_only_that_share`, `test_fr_k9_wait_is_answered_by_the_kernel`, `test_fr_k9_ws_upgrade_is_answered_with_101`(`tests/test_fr_k9_handoff.py`, 사용 가능한 모든 인터프리터). `test_fr_k9_adopted_socket_on_windows`(`tests/test_fr_k9_windows_handoff.py`, Windows에서만 실행하고 다른 곳에서는 건너뜀)
- 상태 메모(#49): `ws`는 `101`, 제어 프레임, 2025 동기화 메시지(PROTOCOL §5)와 `read`·`history` 걸러내기까지 구현됐습니다(`darkpyonix/kernel/_streams.py`, `_wsync.py`). 테스트: `test_fr_k9_ws_streams_close_closes_the_socket`, `test_fr_k9_ws_presence_carries_capabilities`(`tests/test_fr_s9_ws.py`).

### FR-K10 커널 접근 토큰 보관 — `Done` (사용자 결정 2026-10-04, 구현됨 #48, `tests/test_pr_7_tokens.py` 통과)
INTENT D17, PROTOCOL §6. 사용자 결정(2026-10-04): "커널이 들고 있게". 커널은 자기 접근 토큰(초기, 로그인, 공유, SPEC FR-A6)의 주인입니다. 매니저의 `tokens.issue`, `tokens.verify`, `tokens.revoke`, `tokens.list` 요청에 답하고, 토큰은 SHA-256 해시와 능력 집합으로만 영속화합니다. 커널은 다시 뜨면 저장소를 읽어 옵니다. 자기 파일이 지워진 것을 알아채면 저장소를 지웁니다. 저장소는 커널만 읽고 쓰며, 위치는 노트북 옆 `__runs__/<파일>/tokens.json`입니다(PROTOCOL §6) *[leader decision, 2026-12-05]*. 표준 라이브러리(`secrets`, `hashlib`, `hmac`, `json`, `os.replace`)만 씁니다.
- 수용 기준(사용 가능한 모든 인터프리터, NFR-K1):
  - `tokens.issue`로 받은 토큰을 `tokens.verify`가 그 능력 집합과 함께 확인합니다. 저장소에는 토큰 값이 없습니다.
  - 커널을 `shutdown`하고 다시 띄워도 같은 토큰이 확인됩니다.
  - `tokens.revoke {share_id}` 뒤 그 토큰은 `valid: false, revoked: true`이고, 그 공유로 넘겨받은 스트림이 닫힙니다.
  - 파일을 지우면 커널이 1초 안에 저장소를 지웁니다.
- 테스트(`tests/test_pr_7_tokens.py`): `test_pr_7_issue_returns_the_token_once`, `test_fr_a5_tokens_survive_a_new_kernel_process`, `test_fr_a5_revoke_closes_streams_and_reissue_gives_a_new_token`, `test_fr_a5_file_deleted_removes_the_store`, `test_fr_k10_store_holds_hashes_only_and_is_private`

## 3. 실행 (X)

### FR-X1 전체 실행과 셀 실행 — `Done`
`run`은 `mode: all`(프리앰블과 모든 셀을 순서대로)과 `mode: cells`(프리앰블이 아직 실행되지 않았으면 먼저 실행, 그다음 지정한 셀)를 받습니다. `source`가 오면 디스크 파일 대신 그 텍스트를 파싱합니다(저장하지 않은 편집기 버퍼). 실행 네임스페이스의 `__name__`은 `"__main__"`, `__file__`은 파일 경로입니다.
- 수용 기준: 전체 실행의 출력이 `python file.py`의 출력과 같습니다(FR-F5). 셀 실행은 지정한 셀만 실행합니다. 앞 셀에서 만든 변수는 다음 실행에도 남습니다.
- 테스트: `test_fr_x1_run_all_matches_plain_python`, `test_fr_x1_run_cells_keeps_namespace`, `test_fr_x1_source_overrides_file_and_file_is_main`, `test_e2e_run_all_logs_and_outputs`(실제 커널 프로세스)

### FR-X2 셀 실행 의미 — `Done`
셀 본문은 `exec`로 실행하되, 마지막 문장이 식이면 그 값을 `execute_result`로 내고 `_`에 저장합니다(값이 `None`이면 내지 않음). 실패하면 `error` 출력(ename, evalue, traceback)을 내고 그 실행의 남은 셀을 건너뜁니다.
- 수용 기준: `x = [i**2 for i in range(5)]; x` 셀이 `execute_result`로 `[0, 1, 4, 9, 16]`을 냅니다. traceback에 커널 내부 프레임이 들어가지 않습니다.
- 테스트: `test_fr_x2_last_expression_is_execute_result`, `test_fr_x2_error_stops_run_and_hides_kernel_frames`, `test_fr_x2_syntax_error_is_an_error_output`

### FR-X3 바쁠 때의 정책 — `Done`
실행 중에 `run`이 오면 기본(`on_busy: reject`)은 `busy` 오류이고, `data`에 현재 실행 요약이 들어갑니다. `on_busy: queue`이면 대기열에 넣고 `position`을 돌려줍니다. 대기열은 들어온 순서로 실행합니다.
- 수용 기준: 같은 파일에 `run`을 연달아 두 번 보내면 두 번째가 `busy`를 받습니다. `queue`로 보내면 첫 실행이 끝난 뒤 실행됩니다.
- 테스트: `test_fr_x3_second_run_is_rejected_when_busy`, `test_fr_x3_queued_run_waits_its_turn`, `test_e2e_interrupt_keeps_state_and_busy_is_rejected`(실제 커널 프로세스)

### FR-X4 인터럽트 — `Done`
`interrupt`는 실행 중인 셀에 `KeyboardInterrupt`를 일으킵니다. 네임스페이스와 커널 프로세스는 그대로 남고, 실행은 `interrupted`로 끝나며, 대기열은 유지합니다.
- 수용 기준: `while True: step += 1` 셀을 인터럽트하면 1초 안에 실행이 `interrupted`로 끝나고, 이어지는 실행에서 `step`을 읽을 수 있습니다.
- 테스트: `test_fr_x4_interrupt_stops_cell_and_keeps_state`, `test_e2e_interrupt_keeps_state_and_busy_is_rejected`(실제 커널 프로세스)

### FR-X5 출력 캡처 — `Done`
`sys.stdout`/`sys.stderr` 쓰기는 `stream` 출력이 됩니다. 파일 디스크립터 1·2에 직접 쓰는 출력(C 확장, 하위 프로세스)도 파이프로 받아 같은 스트림에 넣습니다. `display()`와 IPython식 `_repr_*_` 프로토콜(`_repr_mimebundle_`, `_repr_html_`, `_repr_png_`, `_repr_markdown_`, `_repr_json_`)은 `display_data`/`execute_result` MIME 번들이 됩니다.
- 수용 기준: `os.write(1, b"x\n")`와 `subprocess.run(["echo","y"])`의 출력이 해당 셀의 `stream` 출력에 나타납니다. `_repr_html_`이 있는 객체를 마지막 식으로 두면 `text/html`이 있는 `execute_result`가 나옵니다.
- 테스트: `test_fr_x5_fd_level_output_is_captured`, `test_fr_x5_repr_protocol_becomes_mime_bundle`

### FR-X6 matplotlib — `Done`
matplotlib이 설치된 인터프리터에서는 커널이 `plt.show()`와 셀 끝에 남은 그림을 `image/png` `display_data`로 냅니다(`text/plain`은 그림의 `repr`). 낸 그림은 닫으므로 다음 셀이 같은 그림을 다시 내지 않습니다. 셀이 오류로 끝나도 그때까지 그린 그림은 냅니다.

커널은 matplotlib을 import하지 않습니다. 사용자 코드가 `matplotlib.pyplot`을 처음 import할 때, 그 시점에 백엔드가 아직 정해지지 않았으면(`MPLBACKEND`, matplotlibrc, `matplotlib.use()` 어디에서도 정하지 않음) 커널의 백엔드 `module://darkpyonix._mplbackend`를 고릅니다. 사용자가 백엔드를 정했으면 그대로 둡니다. 커널은 환경 변수를 바꾸지 않으므로 하위 프로세스의 matplotlib에는 영향이 없습니다. `darkpyonix._mplbackend`는 matplotlib이 불러오는 모듈이라 `matplotlib`을 import할 수 있는 유일한 커널 모듈입니다(NFR-K2의 예외).
- 수용 기준:
  - `plt.plot([1,2]); plt.show()` 셀이 PNG `display_data` 하나를 내고, 실행 기록에도 남습니다.
  - `show()` 없이 `plt.plot([1,2])`로 끝나는 셀도 셀 끝에 PNG 하나를 내고, 다음 셀은 그 그림을 다시 내지 않습니다.
  - matplotlib을 쓰지 않는 실행 뒤 커널 프로세스의 `sys.modules`에 `matplotlib`이 없습니다.
  - pyplot import 전에 `matplotlib.use("agg")`로 백엔드를 정한 셀은 PNG를 내지 않습니다.
- 테스트: `test_fr_x6_matplotlib_show_emits_png`, `test_fr_x6_figure_left_at_cell_end_is_shown_once`, `test_fr_x6_kernel_does_not_import_matplotlib`, `test_fr_x6_user_chosen_backend_is_kept` (matplotlib이 없는 인터프리터에서는 skip, 셋째 테스트는 모든 인터프리터에서 실행)

### FR-X7 병렬 묶음 경계와 실행 단위 — `Done` ([user, 2026-11-22] 합의, 이슈 #7, CI 실행 45060928376(develop `256c8a7`과 같은 트리, 2026-11-22)의 Python 잡(Ubuntu 3.8·3.10·3.12·3.13·3.14, macOS 3.13)에서 이 항목의 시험이 건너뜀 없이 통과. Windows Python 잡은 파이프·핸드오프 시험만 돌림)
근거: [proposals/cells-parallel-interop.md](proposals/cells-parallel-interop.md) §3.1~§3.2, `docs/examples/darkpyonix_format.py`, INTENT D25(2026-11-22 오너 결정). 묶음은 `[parallel]` 셀에서 시작해 그 뒤 처음 나오는 `[concurrent]` 셀(예시 파일 철자 `concorrunt` 포함)에서 끝나고, 두 셀 사이가 묶인 셀입니다. 묶음은 겹치지 않습니다. 파서는 셀마다 계산 필드 `group: {head, end} | null`을 돌려주고 파일에는 쓰지 않습니다(공개 표면은 FR-F7의 `Cell.to_dict()`, OpenAPI `DocumentCell`, FR-R4 문서 셀과 같습니다). 실행 요청에 묶음 안의 셀이 하나라도 있으면 커널은 실행 범위를 묶음 전체 `head..end`로 넓힙니다. `[concurrent]` 전에 `[parallel]`이 다시 나오거나 파일이 끝나면 닫히지 않은 묶음이고, 그 셀들은 일반 셀처럼 차례로 실행되며 표준 오류에 경고가 한 줄 나옵니다. 앞에 `[parallel]`이 없는 `[concurrent]`는 일반 셀입니다.
- 철자 규칙 (`[provisional]`, 오너 결정 대기): 예시 파일(`docs/examples/darkpyonix_format.py`)은 `# %% [concorrunt]`로, 초안 문서는 `[concurrent]`로 표기합니다. 오너가 최종 철자를 정할 때까지 파서는 `concorrunt`와 `concurrent` 두 철자를 같은 의미로 모두 받아들이고, 새로 직렬화할 때는 예시 파일 철자(`concorrunt`)를 씁니다(기존 셀의 라운드트립에서는 평소처럼 `raw_type`을 그대로 보존). 테스트는 두 철자를 모두 검증합니다.
- 수용 기준:
  - `docs/examples/darkpyonix_format.py`의 `[parallel]`..`[concorrunt]`과 `[parallel]`..`[concurrent]`가 모두 묶음 하나(묶인 셀 2개)로 파싱됩니다.
  - `mode: cells`에 묶인 셀 하나만 주어도 묶음 전체가 실행되고, `run.started.cells`에 넓힌 목록이 들어갑니다.
  - 닫히지 않은 묶음은 오류 없이 보존되고, 일반 셀로 차례로 실행되며 경고가 한 줄 나옵니다.
- 테스트: `test_fr_x7_parallel_group_bounds`, `test_fr_x7_running_one_member_runs_the_group`, `test_fr_x7_unterminated_group_runs_sequentially`

### FR-X8 `darkpyonix.run_parallel` — `Done` ([user, 2026-11-22] 합의, 이슈 #7, CI 실행 45060928376(develop `256c8a7`과 같은 트리, 2026-11-22)의 Python 잡(Ubuntu 3.8·3.10·3.12·3.13·3.14, macOS 3.13)에서 이 항목의 시험이 건너뜀 없이 통과. Windows Python 잡은 파이프·핸드오프 시험만 돌림)
근거: 제안 §3.3~§3.4, `docs/examples/darkpyonix_format.py`, INTENT D25(2026-11-22 오너 결정). `run_parallel(*items, fail_fast=False, max_threads=None)`은 표준 라이브러리(`asyncio`, `concurrent.futures`, `contextvars`)만 씁니다. awaitable은 새 이벤트 루프 하나에서 `asyncio.gather`로 함께 기다리고, 루프는 메인 스레드에서 돕니다(FR-K5). 인자 없는 callable은 같은 루프의 `run_in_executor`로 `ThreadPoolExecutor`(최대 `max_threads`, 기본은 항목 수)에서 돌립니다. 그 밖의 값은 아무것도 실행하기 전에 `TypeError`입니다. 반환값은 항목 순서대로의 결과 목록입니다. 이벤트 루프가 이미 도는 스레드에서 부르면 `RuntimeError`입니다. 묶인 셀은 awaitable이나 callable을 `__co_routines__`에 모으기만 하고 실제 동시 실행은 `[concurrent]` 셀의 `run_parallel`에서만 일어나므로, `python file.py`에서도 순서와 의미가 같습니다(FR-F5).
- 수용 기준:
  - `asyncio.sleep(1)`을 하는 코루틴 3개가 1.5초 안에 끝나고, 결과가 항목 순서대로 나옵니다.
  - 코루틴 안에서 `threading.current_thread() is threading.main_thread()`가 `True`입니다.
  - `time.sleep(1)`을 하는 callable 3개도 1.5초 안에 끝납니다.
  - 정수를 넘기면 아무것도 실행되기 전에 `TypeError`가 납니다.
  - 같은 파일을 `python file.py`로 돌려도 결과가 같습니다.
- 테스트: `test_fr_x8_run_parallel_awaits_concurrently_on_main_thread`, `test_fr_x8_callables_run_in_threads`, `test_fr_x8_same_under_plain_python`

### FR-X9 병렬 출력 라우팅과 셀 상태 — `Done` ([user, 2026-11-22] 합의, 이슈 #7, CI 실행 45060928376(develop `256c8a7`과 같은 트리, 2026-11-22)의 Python 잡(Ubuntu 3.8·3.10·3.12·3.13·3.14, macOS 3.13)에서 이 항목의 시험이 건너뜀 없이 통과. Windows Python 잡은 파이프·핸드오프 시험만 돌림)
근거: 제안 §3.5~§3.6, `docs/examples/darkpyonix_format.py`, INTENT D25(2026-11-22 오너 결정). 커널은 묶인 셀이 실행되는 동안 `__co_routines__`에 새로 들어간 항목을 그 셀에 연결하고, `run_parallel`은 항목마다 `contextvars` 값(현재 셀)을 둔 컨텍스트에서 실행합니다. 출력 라우터(FR-X5)는 `sys.stdout`/`sys.stderr` 쓰기와 `display()`를 그 값의 셀로 보냅니다. 어느 셀에도 연결되지 않은 항목의 출력과 파일 디스크립터 1·2에 직접 쓴 출력은 `[concurrent]` 셀로 갑니다. 묶인 셀의 `cell.started`는 그 셀의 수집 단계가 시작될 때, `cell.finished`는 그 셀에 연결된 항목이 모두 끝날 때 나갑니다. 그래서 `running` 셀이 여러 개일 수 있습니다. `cell.started`에는 선택 필드 `group: {head, end}`가 더해집니다(PR-4의 필드 추가 규칙, PROTOCOL §3.4).
- 수용 기준:
  - 묶인 셀 A와 B의 코루틴이 각각 `print`한 줄은 A와 B의 `stream` 출력에만 들어갑니다.
  - A와 B가 동시에 `running`입니다.
  - A의 `cell.finished`는 A의 코루틴이 끝날 때 나가고, `cell.started`에 `group`이 들어갑니다.
  - 연결되지 않은 항목의 출력은 `[concurrent]` 셀에 들어갑니다.
- 테스트: `test_fr_x9_member_output_goes_to_its_cell`, `test_fr_x9_members_finish_independently`

### FR-X10 병렬 실패 — `Done` ([user, 2026-11-22] 합의, 이슈 #7, CI 실행 45060928376(develop `256c8a7`과 같은 트리, 2026-11-22)의 Python 잡(Ubuntu 3.8·3.10·3.12·3.13·3.14, macOS 3.13)에서 이 항목의 시험이 건너뜀 없이 통과. Windows Python 잡은 파이프·핸드오프 시험만 돌림)
근거: 제안 §3.7, `docs/examples/darkpyonix_format.py`, INTENT D25(2026-11-22 오너 결정). 기본(`fail_fast=False`)에서는 한 항목이 예외를 내도 나머지는 끝까지 돕니다. 실패한 항목의 traceback은 그 항목이 연결된 셀의 `error` 출력이 되고 그 셀은 `error`입니다. 모든 항목이 끝나면 `run_parallel`은 `.errors`에 `[(항목 위치, 예외)]`를 담은 `darkpyonix.ParallelError`를 냅니다(`ExceptionGroup`은 3.8에 없어서 쓰지 않음). 그래서 `[concurrent]` 셀도 `error`이고, FR-X2대로 그 실행의 남은 셀은 건너뜁니다. `fail_fast=True`이면 처음 실패할 때 남은 awaitable을 취소하고 스레드 항목에는 중단을 요청합니다.
- 수용 기준:
  - 기본값에서 A가 예외를 내도 B는 끝까지 돕니다.
  - A에는 `error` 출력이 나오고, `[concurrent]` 셀에는 `.errors`에 A의 예외를 담은 `ParallelError`가 나옵니다.
  - 그 실행의 다음 셀은 건너뜁니다.
  - `fail_fast=True`이면 B가 취소됩니다.
- 테스트: `test_fr_x10_failure_waits_for_siblings_then_raises`, `test_fr_x10_fail_fast_cancels_siblings`, `test_fr_x10_fail_fast_interrupts_a_busy_thread_without_waiting_on_imports`(#157: 스레드 항목이 있으면 `run_parallel`이 시작 전에 `PyThreadState_SetAsyncExc`를 찾아 두어, 중단이 바쁜 스레드 옆의 첫 `ctypes` import를 기다리지 않음)

### FR-X11 병렬 인터럽트 — `Done` ([user, 2026-11-22] 합의, 이슈 #7, CI 실행 45060928376(develop `256c8a7`과 같은 트리, 2026-11-22)의 Python 잡(Ubuntu 3.8·3.10·3.12·3.13·3.14, macOS 3.13)에서 이 항목의 시험이 건너뜀 없이 통과. Windows Python 잡은 파이프·핸드오프 시험만 돌림)
근거: 제안 §3.7, `docs/examples/darkpyonix_format.py`, INTENT D25(2026-11-22 오너 결정). FR-X4를 병렬 묶음으로 넓힙니다. `run_parallel`은 메인 스레드에서 받은 `KeyboardInterrupt`를 잡아 남은 태스크를 모두 취소하고, 아직 도는 스레드 항목에는 `PyThreadState_SetAsyncExc`로 `KeyboardInterrupt`를 보냅니다(최선의 시도. C 코드 안에서 막힌 스레드는 그 호출이 돌아올 때까지 멈추지 않음). 스레드를 최대 1초 기다린 뒤 `KeyboardInterrupt`를 다시 일으킵니다. 실행과 아직 끝나지 않은 묶인 셀은 `interrupted`로 끝나고, 네임스페이스는 남습니다. 커널을 죽이지 않습니다.
- 수용 기준: `while True: await asyncio.sleep(0.01)` 코루틴 2개와 `while True: n += 1` 스레드 callable 1개로 된 묶음을 인터럽트하면 1초 안에 실행이 `interrupted`로 끝나고, 세 항목이 모두 멈추며, 네임스페이스가 남습니다.
- 테스트: `test_fr_x11_interrupt_cancels_tasks_and_threads`

### FR-X12 프로세스 실행 (`Draft`, 1.0 이후, 오너 결정 2026-11-22)
근거: 제안 §3.8. `run_parallel(*callables, executor="process")`는 `ProcessPoolExecutor`로 돌립니다. 항목은 pickle할 수 있는 callable이어야 하고(사용자 프로세스 안의 일이며 와이어로 받은 것이 아님), 커널은 spawn 자식이 `python file.py`처럼 파일을 다시 import하도록 `__main__`과 `__file__`을 둡니다. 인터럽트는 자식에게 SIGINT로 전달하고 죽이지 않습니다.
- 수용 기준: pickle 가능한 CPU 작업 callable 2개가 프로세스 두 개에서 돌고 결과가 항목 순서대로 나옵니다. 인터럽트하면 자식이 SIGINT로 멈추고 실행은 `interrupted`입니다.
- 테스트: `test_fr_x12_process_executor_runs_picklable_callables`

## 4. 실행 기록 (R)

### FR-R1 자동 기록 — `Done` (커널 세션당 기록 하나, 오너 결정 2026-12-12, INTENT D8, #196; 로컬 파이썬 710건 통과, CI 실행 48963632358 19개 잡 통과)
모든 실행은 `<파일 폴더>/__runs__/<파일 이름>/<session_id>.ipynb`에 nbformat 4.5 노트북으로 기록됩니다. 기록은 커널 세션마다 하나입니다. 세션은 커널이 뜨거나 재시작할 때 시작하고, 기록 파일은 그 세션의 첫 실행이 시작될 때 만들어집니다(실행이 없는 세션은 파일을 남기지 않습니다). `session_id`는 그 첫 실행의 `run_id`와 같습니다. `run_id`는 `YYYYMMDD-HHMMSS-<4 hex>`(UTC)입니다.
- 같은 세션의 다음 실행은 같은 파일에 들어갑니다. 셀은 파일 셀 번호(`index`) 순으로 한 번씩만 나오고, 같은 셀을 다시 실행하면 주피터처럼 그 셀의 출력을 새 실행의 출력으로 바꾸고 `execution_count`를 올립니다. `execution_count`는 세션 안에서 셀을 실행할 때마다 1씩 오릅니다.
- 노트북 `metadata.darkpyonix`에는 세션 필드 `session_id`, `session_started_at`, `kernel_id`, `file`, `python`, `host`, `runs`와, 그 세션에서 가장 최근에 시작한 실행의 필드 `run_id`, `file_sha256`, `mode`, `cells`, `params`, `status`, `started_at`, `ended_at`, `started_by`, `interrupted_by`가 들어갑니다. `runs`는 세션의 실행 요약(`RunSummary`와 같은 필드) 목록이고 최신순입니다.
- 셀마다 `metadata.darkpyonix`에 `index`, `type`, `title`, `source_sha256`, `status`, `started_at`, `ended_at`, 그리고 그 출력을 낸 실행의 `run_id`가 들어갑니다.
- 실행 하나를 가리키는 읽기(`__runs__[run_id]`, `latest`, `current`, `GET /kernels/{id}/runs/{run_ref}`)는 그 실행이 든 세션 기록을 돌려주되, 실행 필드(`run_id`, `mode`, `cells`, `params`, `status`, `started_at`, `ended_at`, `started_by`, `interrupted_by`)만 그 실행의 값으로 바꿉니다. `file_sha256`은 가장 최근 실행의 값이고, 셀마다의 `source_sha256`이 그 셀을 실행한 소스입니다. 그래서 가장 최근에 시작한 실행을 읽으면 파일 내용과 같습니다.
- 옛 기록(실행마다 파일 하나, `session_id` 없음)은 읽을 때 한 번 세션 기록으로 옮겨 씁니다. `session_id`는 그 `run_id`, `runs`는 그 실행 하나, 셀의 `run_id`는 그 실행입니다. 이 옮김은 2027-06-30에 지웁니다.
- 수용 기준:
  - 한 커널 세션에서 셀을 하나씩 세 번 실행하면 기록 파일은 하나이고, `runs`에 실행 세 개가 최신순으로 있습니다.
  - 같은 셀을 두 번 실행하면 그 셀은 기록에 한 번만 있고, 출력은 두 번째 실행의 것이며 `execution_count`가 올라 있습니다.
  - 재시작한 뒤의 실행은 새 기록 파일에 들어갑니다.
  - 실행 기록이 `nbformat.validate`를 통과합니다(테스트 환경에 nbformat이 있을 때). 표준 라이브러리 `json`으로 읽은 구조가 위 필드를 모두 가집니다.
  - 옛 실행별 기록 파일이 있는 폴더를 열면 그 파일이 세션 기록 모양으로 바뀌고, 목록과 읽기가 그대로 됩니다.
- 구현 메모: 4 hex 접미사는 무작위라 한 초에 30번 실행하면 약 1% 확률로 `run_id`가 겹칩니다(#57). 한 프로세스 안에서는 같은 초에 이미 쓴 접미사를 건너뛰어 `run_id`가 겹치지 않게 합니다.
- 테스트: `test_fr_r1_run_ids_are_unique_within_a_second`, `test_fr_r1_run_log_is_valid_nbformat`, `test_fr_r1_index_lists_runs_newest_first_and_is_rebuilt_when_corrupt`, `test_fr_r1_cell_runs_in_one_session_share_one_record`, `test_fr_r1_rerun_replaces_the_cell_and_raises_execution_count`, `test_fr_r1_restart_starts_a_new_record`, `test_fr_r1_per_run_records_are_migrated_on_read`

### FR-R2 실행 중 저장 — `Done`
커널은 실행 중에도 기록을 최대 1초 간격으로 원자적으로(임시 파일 → `os.replace`) 다시 씁니다. `index.json`에는 최신순 실행 요약(`run_id`, `session_id`, `status`, `started_at`, `ended_at`, `mode`)을 둡니다.
- 수용 기준: 실행 중에 커널을 `SIGKILL`로 죽여도 기록 파일은 유효한 JSON이고, 죽기 1초 전까지의 출력이 들어 있습니다. 상태는 `running`으로 남고, 다음 커널이 그 파일을 열면 기록의 상태와 `runs`에서 끝나지 않은 실행을 `crashed`로 바꿉니다.
- 테스트: `test_fr_r2_log_survives_kernel_kill`, `test_fr_r2_update_is_throttled`, `test_fr_r2_recover_leaves_this_processes_current_run_alone`, `test_fr_r2_slow_writes_shrink_the_interval_to_keep_the_one_second_bound`, `test_fr_r2_real_kernel_killed_mid_run_is_recovered_as_crashed`(실제 커널을 다음 다시 쓰기 직전, 즉 가장 불리한 순간에 `SIGKILL`하고, 셀이 찍은 모든 출력 중 죽기 1초 전보다 오래된 것이 기록에 다 있는지 확인한 뒤, 같은 파일로 새 커널을 띄워 기록이 `crashed`가 되는지 봅니다)
- 구현 메모: 다시 쓰기 주기는 스냅숏 시작부터 다음 스냅숏 시작까지 0.8초(`runs.WRITE_INTERVAL`)입니다. 1초 주기로는 캡처 라우터의 폴링 지연(최대 20 ms)과 쓰기 시간이 더해져 가장 불리한 순간에 1.01–1.04초 전 출력이 빠졌습니다(2026-10-03 측정).
- 느린 쓰기(#77): 스냅숏은 렌더링과 교체가 끝나야 보이므로, 가장 불리한 순간에 빠지는 가장 오래된 출력은 `WRITE_INTERVAL`에 직전 쓰기 소요 시간을 더한 만큼 오래됩니다. 부하가 큰 macOS 러너에서 쓰기가 0.3초 가까이 걸려 1.094초가 측정되었습니다. 그래서 다음 간격은 `min(0.8, max(0.25, 0.85 - 직전 쓰기 소요))`로 줄입니다(`runs.STALENESS_BUDGET`, `runs.MIN_WRITE_INTERVAL`). 쓰기가 빠르면 0.8초 그대로입니다. 이 경계는 실제 경과 시간이 아니라 스케줄에서 검증합니다.
- 측정(2026-10-03, Mac mini 8코어, 가장 불리한 순간에 죽임): 기록에 없는 가장 오래된 출력이 죽기 0.79–0.86초 전. CPU를 16개 바쁜 루프로 2배 초과 점유한 상태에서도 0.77–0.86초.

### FR-R3 매직 변수 `__runs__` — `Done`
커널 네임스페이스에는 `__runs__` 객체가 있습니다.

| 표현 | 값 |
|---|---|
| `__runs__.current` | 진행 중인 실행의 기록 노트북 dict(FR-R1의 실행 하나 읽기), 없으면 `None` |
| `__runs__.latest` | 가장 최근에 끝난 실행의 노트북 dict, 없으면 `None` |
| `__runs__[run_id]`, `__runs__[-1]` | 해당 실행의 노트북 dict |
| `__runs__.list(limit=20)` | 최신순 요약 목록 |
| `__runs__.dir` | 기록 폴더 경로(str) |

최신순은 `started_at`(밀리초), 같으면 `run_id` 순입니다. `run_id` 끝의 4 hex는 무작위라 순서를 정하지 못하므로, 커널은 한 프로세스 안에서 실행 시작 시각을 항상 이전보다 크게(같은 밀리초면 1ms 올려) 기록합니다. 그래서 같은 초에 시작한 실행도 시작한 순서대로 정렬됩니다.

목적은 실행 기록 `.ipynb`를 `json` import 없이 편하게 다루는 것입니다. 그래서 반환값은 dict이면서 속성 접근도 됩니다. 실행 하나(`RunLog`)와 셀 하나(`CellLog`)는 `dict`의 하위 클래스이고, 그 안의 dict와 list도 같은 방식으로 속성 접근이 됩니다.
- 속성 이름은 먼저 dict의 키에서, 없으면 `metadata.darkpyonix`의 필드에서 찾습니다. 둘 다 없으면 `AttributeError`입니다. 그래서 `run.run_id`, `run.status`, `run.params`, `run.mode`, `run.started_at`, `run.cells`, `cell.index`, `cell.title`, `cell.status`, `cell.source`, `cell.outputs`가 됩니다.
- `run.cells`: 세션 기록에 남은 셀의 목록입니다(그 세션에서 실행된 셀만, 파일 셀 번호 순, 셀마다 최신 출력). `run.cells[i]`는 이 목록의 위치이고, 파일 안의 셀 번호는 `cell.index`입니다.
- `cell.text`: 그 셀의 `stdout` 스트림 출력을 순서대로 이어 붙인 문자열(없으면 `""`). `cell.stderr`: 같은 방식의 `stderr`.
- `cell.result`: 그 셀의 마지막 `execute_result`의 `text/plain` 문자열, 없으면 `None`.
- `run.cell(key)`: 문자열이면 셀 ID(`metadata.darkpyonix.id`), 그다음 제목(`title`)이 같은 첫 셀, 정수면 파일 셀 번호(`index`)가 같은 첫 셀. 없으면 `KeyError`.
- `run.path`: 그 실행이 든 세션 기록 `.ipynb`의 절대 경로(str). 진행 중인 실행도 기록이 쓰이는 경로입니다.
- `run.notebook`: 원본 nbformat dict(속성 접근이 없는 순수 `dict`/`list`). 셀과 세션 필드는 `json.load`로 그 파일을 읽은 것과 같고, 실행 필드는 그 실행의 값입니다(FR-R1).
- `__runs__.list()`의 요약도 속성 접근이 됩니다(`s.run_id`, `s.path`).
- `text`, `stderr`, `result`, `path`, `notebook`은 dict의 키가 아니므로 `json.dumps(run)`의 결과는 노트북 그대로입니다. 반환값을 바꿔도 기록은 바뀌지 않습니다.
- 수용 기준(실제 커널 셀 안에서, 사용 가능한 모든 인터프리터에서, NFR-K1):
  - 두 번째 실행의 셀에서 `__runs__.latest.run_id`가 첫 번째 실행의 ID이고, `__runs__.latest.status`가 `"ok"`입니다.
  - `__runs__.latest.cells[1].text`가 첫 실행에서 기록된 둘째 셀의 표준 출력이고, `.stderr`는 표준 오류입니다. 결과 값을 남긴 셀의 `.result`는 그 `repr`이고, 결과가 없는 셀은 `None`입니다.
  - `run.cell("제목")`과 `run.cell(파일 셀 번호)`가 그 셀을 돌려주고, 없는 키는 `KeyError`입니다.
  - `run.path`의 파일을 `json.load`한 값과 `run.notebook`은 셀과 세션 필드가 같고, `type(run.notebook) is dict`입니다.
  - `__runs__.current.run_id`는 지금 실행의 ID이고, `__runs__.current.path`는 그 실행의 기록 경로입니다.
  - `json.dumps(__runs__.latest)`가 성공하고, `json.loads`한 값이 `run.notebook`과 같습니다.
- 테스트: `test_fr_r3_runs_started_in_the_same_second_keep_start_order`, `test_fr_r3_runs_magic_exposes_logs_as_json`, `test_fr_r3_runs_magic_attribute_access_in_kernel_cell`
- 상태 메모 (2026-10-03): 속성 접근(`RunLog`, `CellLog`)을 구현했고, 위 수용 기준을 실제 커널 셀 안에서 이 기기의 모든 인터프리터(3.9, 3.11, 3.13, 3.14, 3.15)로 검증했습니다. 이 기기에는 3.8 인터프리터가 없어 3.8에서는 돌리지 않았고, 코드는 `ast.parse(feature_version=(3, 8))`를 통과합니다.

### FR-R4 기록과 셀 맵핑 — `Done`
매니저의 `GET /kernels/{id}/document`는 파일의 셀 목록에 최신 실행의 출력을 붙여서 돌려줍니다. 맵핑 순서는 `id` → `source_sha256` → `index`이고, 소스 해시가 다르면 `stale: true`로 표시합니다.
- 수용 기준: 실행 뒤 셀 하나를 고치면 그 셀만 `stale: true`이고 출력은 남아 있습니다.
- 테스트: `test_fr_r4_document_maps_latest_outputs_and_marks_stale`, `test_fr_r4_document_without_runs`, Rust `fr_r4_document_is_built_by_the_embedded_python`(`darkpyonix/manager/crates/dpx-kernel/tests/discovery_launch.rs`)

### FR-R5 큰 출력 — `Done`
셀 하나의 스트림 출력이 기록 안에서 `DARKPYONIX_RUN_OUTPUT_LIMIT`(기본 16 MiB)를 넘으면, 넘는 부분은 `<session_id>.cell<index>.log`에 이어 쓰고(셀을 다시 실행하면 새로 씁니다) 노트북에는 그 사실을 알리는 스트림 한 줄을 남깁니다. 실시간 이벤트에는 제한이 없습니다.
- 수용 기준: 20 MiB를 출력하는 셀의 기록 노트북이 17 MiB를 넘지 않고, 사이드카 로그와 합치면 전체 출력이 됩니다.
- 테스트: `test_fr_r5_oversized_stream_spills_to_sidecar`

## 5. 발견 (D)

### FR-D1 멀티캐스트 발견 — `Done`
PROTOCOL §2를 구현합니다. 매니저의 query에 같은 사용자의 모든 커널이 200 ms 안에 응답합니다. 발견은 이 루프백 멀티캐스트 하나입니다(INTENT D4). 그룹 주소와 포트(`239.255.68.80:46880`)는 사용자 결정입니다(2026-10-04, "그대로 사용", PROJECT Q14).
- 수용 기준: 커널 세 개를 띄우고 query 하나를 보내면 세 개의 announce를 받습니다. 다른 `user_tag`의 query에는 응답하지 않습니다.
  - `user_tag`는 OS 계정에서 만들어 홈이 달라도 같으므로(FR-A1), 홈을 지정한 매니저는 announce의 `home`이 자기 홈(심볼릭 링크를 푼 경로)과 다르거나 없으면 버립니다. 응답 수에도 세지 않습니다(PROTOCOL §2.2).
- 테스트: `test_fr_d1_query_finds_all_kernels`, `test_fr_d1_other_user_tag_is_ignored`, `test_fr_d1_listener_sees_announce_and_bye`, `test_fr_d1_announce_from_another_home_is_dropped`, `test_fr_d1_announce_without_home_is_dropped_when_a_home_is_set`(PROTOCOL §2.4: 파이썬 `discover()`도 자기 `DARKPYONIX_HOME`과 다른 `home`이거나 `home`이 없는 announce를 버림), Rust `fr_d1_query_finds_all_kernels`(`darkpyonix/manager/crates/dpx-kernel/tests/discovery_launch.rs`)

### FR-D2 등록 파일 없음 — `Done` (사용자 지시 2026-10-03, 2026-10-05 구현, develop CI 실행 41936239905에서 Rust 테스트와 파이썬 테스트 통과 확인)
커널 등록 파일(`kernels/<kernel_id>.json`)과 `DARKPYONIX_DISCOVERY=registry`는 없습니다. 리더가 사용자 승인 없이 더했던 보조 발견이라 지웠습니다. 사용자(2026-10-03): "커널 등록 파일 써도 된다고 내가 말한 적이 절대 없고요"(INTENT D4, §5).
- 코드: 커널은 등록 파일을 쓰지 않고 `DARKPYONIX_DISCOVERY`를 읽지 않습니다. 매니저는 등록 파일을 읽지 않고 `managers/<pid>.json`도 쓰지 않습니다. 죽은 커널은 `bye`가 없어도 다음 질의에 답하지 않으므로 목록에서 빠집니다(파일을 치울 일이 없습니다).
- 수용 기준: 커널을 띄우고 끈 뒤에도 `DARKPYONIX_HOME/kernels/` 아래에 `.json`이 생기지 않습니다(진단 로그 `.log`만 있음). `DARKPYONIX_DISCOVERY=registry`를 줘도 동작이 같습니다. 다른 홈에 심은 항목은 읽지 않습니다.
- 테스트: `test_fr_d2_kernel_writes_no_registry_file`, `test_fr_d2_registry_env_is_ignored`, `test_fr_d2_killed_kernel_vanishes_without_pruning`, Rust `fr_d2_manager_reads_no_registry_file`, `fr_d2_killed_kernel_vanishes_from_the_list`(`darkpyonix/manager/crates/dpx-kernel/tests/discovery_launch.rs`)

### FR-D3 지원 범위 — `Agreed` (사용자 결정 2026-10-03)
사용자 결정: "멀티캐스트가 막힌 특수한 이상한 상황은 가정하지 말고, wsl 안에서 돌고 있는거에 윈도우에서 연결해야 할 이유도 없어. 안드로이드랑 iOS의 경우 PyREPL 구현처럼 별도 미리 정의된 프로세스 내에서만 노트북이 실행 가능하도록 하면 되는거야."
- 루프백 멀티캐스트가 막힌 환경(멀티캐스트 루프백이 없는 컨테이너 네트워크, 그것을 막는 방화벽·VPN 소프트웨어 등)은 지원 범위 밖입니다. 보조 발견(등록 파일, 커널 ID에서 정하는 결정적 포트)은 두지 않습니다.
- WSL 안에서 도는 커널에 Windows 쪽 매니저나 클라이언트가 붙는 경우는 지원 범위 밖입니다. WSL 안에서는 WSL 안의 매니저를 씁니다.
- Android와 iOS는 데스크톱 발견을 쓰지 않습니다. 앱 안에 미리 정한 프로세스(PyREPL 방식)에서만 노트북을 실행합니다(INTENT D20). 이 경로는 Ember 모바일 앱이 다루고, 이 저장소의 SPEC 범위 밖입니다. 상태: 계획.
- 수용 기준: 이 요구사항은 범위를 정하는 것이라 테스트가 없습니다. FR-D1의 테스트가 지원 범위 안의 동작을 검증합니다.

## 6. 런타임 API와 파일 형식 (F)

### FR-F1 셀 파서 — `Done`
FORMAT §2의 문법(프리앰블, 셀 표식, 제목, 타입, 메타데이터, 셀 식별)을 파싱합니다. 파서는 커널, 매니저, 런타임 API가 공유하며 표준 라이브러리만 씁니다.
- 수용 기준: `docs/examples/darkpyonix_format.py`를 파싱하면 프리앰블 1개와 셀 22개(code 11, markdown 2, binding 2, argparse·shell·parallel·concurrent·cinterop·cppinterop·rustinterop 각 1)가 나오고, 타입, 제목, `@width` 메타데이터, `concorrunt`→`concurrent` 별칭이 FORMAT대로 나옵니다. 파싱 후 다시 직렬화하면 원문과 바이트 단위로 같습니다.
- 테스트: `test_fr_f1_reference_file_parses`, `test_fr_f1_parse_serialize_roundtrip`

### FR-F2 `darkpyonix.markdown` — `Done`
FORMAT §3.2. 커널 안에서는 `text/markdown` `display_data`를 내고(`silent=True`이면 기록에 남기지 않음), 커널 밖에서는 아무것도 하지 않습니다. 모르는 키워드 인자는 경고만 남깁니다.
- 테스트: `test_fr_f2_markdown_in_kernel_and_plain_python`(커널 밖 동작, 경고, `hostctx` 계약), `test_fr_f2_markdown_in_real_kernel_is_display_data_and_silent_is_not_logged`(실제 커널: 두 호출 모두 실시간 `output` 이벤트로 `text/markdown` `display_data`가 나가고, 실행 기록에는 `silent=True`가 아닌 것만 남음)

### FR-F3 `darkpyonix.params` — `Done`
FORMAT §3.3. 값의 우선순위는 실행 요청 `params` → 명령줄 `--name` → `default`입니다.
- 수용 기준: `choices`와 정수 `default`면 인덱스로 고르고, `range`를 벗어난 값은 `ValueError`입니다. `python file.py --model_id swin_t`가 `"swin_t"`를 냅니다.
- 테스트: `test_fr_f3_params_precedence_and_validation`

### FR-F4 `darkpyonix.binding` — `Done`
FORMAT §3.4. 이슈 #6의 참조 구현을 따르되, `binding` 데코레이터만 벗기고 다른 데코레이터는 보존합니다.
- 수용 기준: `[code]` 셀 변수를 참조하는 binding 클래스 본문은 `NameError`를 냅니다. import한 이름과 앞선 binding은 보입니다.
- 테스트: `test_fr_f4_binding_cannot_see_code_cell_variables`

### FR-F5 일반 파이썬과 같은 동작 — `Done`
노트북 파일을 `python file.py`로 실행한 결과(표준 출력, 종료 코드)가 커널 전체 실행의 스트림 출력과 같습니다. 마크다운 출력과 `display`의 MIME 번들은 이 비교에서 뺍니다. 종료 코드 0은 실행 상태 `ok`, 0이 아닌 종료 코드는 `error`에 대응합니다.
- 테스트: `test_fr_x1_run_all_matches_plain_python` (FR-X1과 공유), `test_fr_f5_reduced_reference_runs_under_plain_python`, `test_fr_f5_exit_code_matches_run_status`(실제 커널: 정상 종료 0 ↔ `ok`, 예외 1 ↔ `error`, `sys.exit(3)` ↔ `error`, 중간의 `sys.exit(0)` ↔ `ok`이고 남은 셀을 실행하지 않음. 각 경우 표준 출력도 같음)

### FR-F6 `darkpyonix.run_command` — `Done`
셸 명령을 하위 프로세스로 실행하고 출력을 줄 단위로 스트림 출력으로 보냅니다. `check=True`이면 실패 시 `CalledProcessError`입니다. 인터럽트가 오면 하위 프로세스 그룹에 SIGINT를 전달합니다.
- 테스트: `test_fr_f6_run_command_streams_and_forwards_interrupt`

### FR-F7 레이아웃 메타데이터 — `Done` ([user, 2026-11-22] 합의, 이슈 #7, CI 실행 45060928376(develop `256c8a7`과 같은 트리, 2026-11-22)의 Python 잡(Ubuntu 3.8·3.10·3.12·3.13·3.14, macOS 3.13)에서 이 항목의 시험이 건너뜀 없이 통과. Windows Python 잡은 파이프·핸드오프 시험만 돌림)
근거: 제안 §2, `docs/examples/darkpyonix_format.py`, INTENT D25(2026-11-22 오너 결정). `layout`은 `horizontal`(새 가로 줄 시작, 이미 가로 줄 안이면 그 줄을 닫고 새 줄)과 `vertical`(가로 줄을 닫음) 전환이고, grid를 여닫는 태그는 두지 않습니다. `@layout`이 없는 셀은 앞 셀의 배치를 이어받고, 파일 맨 앞은 `vertical`입니다. `width`는 가로 줄 안의 CSS grid 트랙이고 기본 `1fr`입니다(세로 배치에서는 `null`). `layout: grid`와 모르는 값은 보존하며, `grid`는 `horizontal`로, 모르는 값은 `vertical`로 계산합니다. 파서는 셀마다 계산 필드 `row`(파일 전체에서 0부터 시작하는 가로 줄 번호, 세로면 `null`), `width`(CSS grid 트랙 문자열, 세로면 `null`), `group`(`{head, end} | null`, FR-X7)을 계산해 돌려줍니다. 이 세 필드는 계산된 값이며 파일로 직렬화할 때는 절대 쓰지 않습니다.
- 공개 표면(PR-4 호환 선택 필드): `Cell.to_dict()`, OpenAPI `DocumentCell`, FR-R4 문서 셀(`GET /api/kernels/{id}/document`)이 계산 필드 `row: int | null`, `width: string | null`, `group: {head, end} | null`을 싣습니다.
- 커널은 `row`/`width`를 읽지 않고, 레이아웃은 실행 순서와 실행 단위를 바꾸지 않습니다. 병렬 묶음의 묶인 셀은 `@layout`이 없으면 한 가로 줄로 놓입니다(제안 §2.4).
- 수용 기준 예시(2×2 grid 뒤 일반 셀, 제안 §2.2):

```python
# %% 학습 손실 [code]
# @layout: horizontal
plot(loss)

# %% 검증 손실 [code]
plot(val_loss)

# %% 학습률 [code]
# @layout: horizontal
plot(lr)

# %% GPU 메모리 [code]
# @width: 2fr
plot(mem)

# %% [code]
# @layout: vertical
summary()
```

- 수용 기준:
  - 위 예시(2×2 grid 뒤 일반 셀)를 파싱하면 셀 5개의 `row`가 `[0, 0, 1, 1, null]`이고, 줄별 `width` 트랙이 `["1fr", "1fr"]`, `["1fr", "2fr"]`, 마지막 셀의 `width`는 `null`입니다.
  - `layout: grid`는 원문 그대로 직렬화되면서 `horizontal`로 계산됩니다.
  - 가로 줄의 셀 4개는 파일 순서대로 하나씩 실행됩니다.
  - `Cell.to_dict()`, OpenAPI `DocumentCell`, FR-R4 문서 응답에 `row`, `width`, `group`이 포함되며 다시 직렬화한 파일에는 쓰이지 않습니다.
- 테스트: `test_fr_f7_layout_rows_from_switches`, `test_fr_f7_layout_does_not_change_execution`

### FR-F8 interop 공통: 툴체인 감지, 캐시, 네임스페이스 (`Draft`, 1.0 이후, 오너 결정 2026-11-22)
근거: 제안 §4.1·§4.5, 이슈 #5, INTENT D14·D25(1.0 이후로 미룸). 셀 본문은 파이썬이고, 다른 언어 소스는 `darkpyonix.run_cinterop`/`run_cppinterop`/`run_rustinterop`의 문자열 인자입니다. 셀 타입은 편집기의 하이라이트에만 쓰고 커널은 따로 하는 일이 없습니다. 툴체인(Cython, cppyy, maturin, 컴파일러, cargo)은 사용자 인터프리터에 있을 때만 쓰고, 없으면 무엇이 없는지와 설치 방법을 담은 `darkpyonix.InteropUnavailable`(`ImportError`의 하위 클래스)을 냅니다. C와 Rust 컴파일은 `sys.executable -m …` 하위 프로세스에서 하고, 결과 확장 모듈은 `importlib.util.spec_from_file_location`으로 읽습니다. 캐시 키는 `sha256(언어, 소스, 옵션, 툴체인 버전, EXT_SUFFIX, 플랫폼)`이고 위치는 `$DARKPYONIX_HOME/interop/<lang>/<key>/`입니다. 빌드는 임시 폴더에서 하고 `os.replace`로 옮기며, 같은 키는 OS 잠금으로 한 번만 빌드합니다. 내보낸 이름은 호출한 쪽 전역에 묶고 모듈 객체를 반환합니다(`name=`, `exports=` 선택). 컴파일 중 인터럽트는 하위 프로세스 그룹에 SIGINT로 전달하고 임시 폴더를 지웁니다.
- 수용 기준:
  - 툴체인이 없는 인터프리터에서 `run_cinterop`이 설치 안내를 담은 `InteropUnavailable`을 냅니다. 커널과 `python file.py`에서 같습니다.
  - 같은 소스를 두 번 실행하면 두 번째는 컴파일하지 않습니다.
  - 두 커널이 같은 소스를 동시에 실행해도 빌드는 한 번입니다.
  - 내보낸 이름이 호출한 쪽 전역에 생깁니다.
  - 커널 모듈은 여전히 표준 라이브러리만 import합니다(NFR-K2와 D14의 허용 목록).
- 테스트: `test_fr_f8_missing_toolchain_raises_interop_unavailable`, `test_fr_f8_build_is_cached_by_source_hash`, `test_fr_f8_concurrent_builds_share_one_artifact`

### FR-F9 `darkpyonix.run_cinterop` (Cython) (`Draft`, 1.0 이후, 오너 결정 2026-11-22)
근거: 제안 §4.2, INTENT D25(1.0 이후로 미룸). `run_cinterop(src, *, name=None, exports=None, cflags=(), libraries=())`의 `src`는 Cython 소스(`.pyx`)이고, 날 C는 Cython의 verbatim C 블록으로 넣습니다. 기본으로 내보내는 이름은 `_`로 시작하지 않는 `def`/`cpdef`/`cdef class`입니다. 감지는 `importlib.util.find_spec("Cython")`과 `find_spec("setuptools")`로 하고, 커널 프로세스는 Cython을 import하지 않습니다.
- 수용 기준: 제안 §4.2의 예시를 실행한 뒤 `c_add(1, 2) == 3`입니다. 소스를 고쳐 다시 실행하면 새 정의가 쓰입니다.
- 테스트: `test_fr_f9_cinterop_exports_cpdef_functions` (Cython이나 C 컴파일러가 없으면 skip)

### FR-F10 `darkpyonix.run_cppinterop` (cppyy) (`Draft`, 1.0 이후, 오너 결정 2026-11-22)
근거: 제안 §4.4, INTENT D25(1.0 이후로 미룸). cppyy는 JIT이라 프로세스 안에서, 그 함수 안에서만 import합니다(INTENT D14). 셀 소스는 `namespace __dp_<key[:16]> { … }`로 감싸 정의하므로 고쳐 다시 실행해도 재정의 오류가 나지 않고, 같은 소스를 다시 실행하면 아무것도 하지 않습니다. 기본으로 내보내는 이름은 중괄호 깊이 0의 `class`/`struct`/`enum`/`namespace`/함수 이름이고, 찾지 못하면 `exports=`를 요구하는 오류를 냅니다. 전체 네임스페이스는 `darkpyonix.cpp`(= `cppyy.gbl`)입니다.
- 수용 기준: `struct P { int x; }; int twice(int a) { return 2*a; }`를 실행한 뒤 `twice(2) == 4`이고 `P().x`에 접근됩니다. 같은 이름을 고쳐 다시 실행해도 재정의 오류가 나지 않습니다.
- 테스트: `test_fr_f10_cppinterop_exports_and_redefines` (cppyy가 없으면 skip)

### FR-F11 `darkpyonix.run_rustinterop` (maturin·PyO3) (`Draft`, 1.0 이후, 오너 결정 2026-11-22)
근거: 제안 §4.3, INTENT D25(1.0 이후로 미룸). `run_rustinterop(src, *, name=None, exports=None, dependencies=None, release=True)`의 `src`는 `#[pyfunction]`/`#[pyclass]`/`#[pymethods]` 항목입니다. 커널이 `cdylib` 크레이트(`pyo3`의 `abi3-py38`)와 `#[pymodule]`을 만들고(소스에 이미 있으면 그것을 씀), `sys.executable -m maturin build`로 휠을 만든 뒤 `zipfile`로 확장 모듈을 꺼냅니다. cargo 대상 폴더는 `$DARKPYONIX_HOME/interop/rust/target-<abi>`를 함께 쓰고 잠금으로 동시 빌드를 막습니다. 감지는 `find_spec("maturin")`과 `shutil.which("cargo")`로 합니다.
- 수용 기준: 제안 §4.3의 예시를 실행한 뒤 `fib(10) == 55`입니다. 두 번째 실행은 캐시를 씁니다. 빌드 중 인터럽트하면 cargo가 멈추고 임시 폴더가 남지 않습니다.
- 테스트: `test_fr_f11_rustinterop_builds_pyo3_module` (maturin이나 cargo가 없으면 skip. CI에서 확인하며, 하위 에이전트는 이 테스트를 돌리지 않습니다)

### FR-F12 데이터 형식 함수 `json`/`toml`/`yaml` — `Done` ([user, 2026-11-22] 합의, 이슈 #5, CI 실행 45060928376(develop `256c8a7`과 같은 트리, 2026-11-22)의 Python 잡(Ubuntu 3.8·3.10·3.12·3.13·3.14, macOS 3.13)에서 이 항목의 시험이 건너뜀 없이 통과. Windows Python 잡은 파이프·핸드오프 시험만 돌림)
근거: 제안 §5.1~§5.3, 이슈 #5, INTENT D25(2026-11-22 오너 결정). `darkpyonix.json/toml/yaml(text, target="_")`는 파싱한 값을 반환하면서 호출한 쪽 전역의 `target` 이름(기본 `_`, `None`이면 묶지 않음)에도 묶습니다. 그래서 `_`를 설정하지 않는 `python file.py`에서도 같습니다. `json`은 표준 `json`, `toml`은 3.11 이상에서 `tomllib`, 3.8~3.10에서는 `darkpyonix/kernel/_vendor/tomli/`에 `LICENSE`와 함께 내장한 순수 파이썬 TOML 1.0 파서(tomli, MIT, 3.8 호환 버전 고정), `yaml`은 설치된 PyYAML의 `safe_load`(함수 안에서만 import, INTENT D14)입니다. PyYAML이 없으면 `InteropUnavailable`입니다. 대상 변수를 주석 메타데이터로 두지 않습니다.
- 수용 기준:
  - 3.8과 3.12에서 `darkpyonix.toml(...)`이 같은 `dict`를 냅니다.
  - `target="cfg"`이면 `cfg`가, 기본값이면 `_`가 생기고, `python file.py`에서도 같습니다.
  - PyYAML이 없으면 `yaml()`이 `InteropUnavailable`을 냅니다.
- 테스트: `test_fr_f12_toml_on_all_interpreters`, `test_fr_f12_target_binds_in_plain_python`, `test_fr_f12_yaml_requires_pyyaml`

### FR-F13 `darkpyonix.sql` — `Done` ([user, 2026-11-22] 합의, 이슈 #5, CI 실행 45060928376(develop `256c8a7`과 같은 트리, 2026-11-22)의 Python 잡(Ubuntu 3.8·3.10·3.12·3.13·3.14, macOS 3.13)에서 이 항목의 시험이 건너뜀 없이 통과. Windows Python 잡은 파이프·핸드오프 시험만 돌림)
근거: 제안 §5.3, 이슈 #5, INTENT D25(2026-11-22 오너 결정). `darkpyonix.sql(query, target="_", params=None, con=None)`은 DB-API 2.0 연결 `con`을 쓰고, 없으면 `darkpyonix.sql.connection`, 그것도 없으면 프로세스마다 하나인 `sqlite3` 메모리 DB를 씁니다. 결과는 `.columns`가 있는 튜플 리스트 `darkpyonix.SQLResult`이고 `_repr_html_`로 표를 그립니다. 행이 없는 문장은 `rowcount`만 담습니다. 값은 `params`로만 넘기고, 문자열 치환은 두지 않습니다(SQL 주입). `.to_pandas()`는 사용자 코드가 이미 pandas를 import했을 때만 됩니다.
- 수용 기준:
  - 기본 연결은 sqlite 메모리 DB이고 셀 사이에 유지됩니다.
  - `params`로 값을 바인딩합니다.
  - 결과의 `columns`와 행이 맞고, 마지막 식이면 `text/html` `execute_result`가 나옵니다.
  - `con=`으로 다른 DB-API 연결을 씁니다.
- 테스트: `test_fr_f13_sql_default_sqlite_and_params`, `test_fr_f13_sql_result_renders_html`

### FR-F14 마크다운 셀의 마크업 언어 (`Agreed`, [user, 2026-11-22], 이슈 #3)
근거: INTENT D24, FORMAT §2.3·§3.2. `.pynb` 마크다운 셀은 기본 `markdown` 외에 추가 마크업 언어를 선언할 수 있으며, v1 확장 언어는 `quarkdown`입니다.
- **셀 메타데이터**: `# @markup: <언어>`를 파싱해 셀 메타데이터에 보존하고 직렬화 시 바이트 그대로 유지합니다(생략 시 기본값 `markdown`).
- **런타임 API**: `darkpyonix.markdown(text, *, silent=False, markup="markdown")`은 `markup` 값(소문자 정규화, 공백 제거)에 따라 `display_data` MIME 번들을 결정합니다.
  - `"markdown"`(기본): `{"text/markdown": text, "text/plain": text}`(기존 FR-F2와 동일).
  - `"quarkdown"`: `{"text/vnd.darkpyonix.quarkdown": text, "text/plain": text}` 및 출력 `metadata`에 `{"darkpyonix": {"markup": "quarkdown"}}`을 담습니다.
  - 알 수 없는 언어 값(`<lang>`): 오류를 내지 않고 `{"text/vnd.darkpyonix.<lang>": text, "text/plain": text}`와 `metadata.darkpyonix.markup = "<lang>"`으로 내보냅니다.
- **표준 라이브러리 전용 및 일반 파이썬 호환**: 커널은 마크업 파서나 외부 바이너리를 불러오지 않습니다(NFR-K2). `python file.py`로 실행하면 `markup="quarkdown"` 호출도 아무것도 출력하지 않습니다(FR-F5).
- **클라이언트 렌더링 및 격리**: 매니저는 출력 번들을 변경 없이 전달·기록합니다. Ember는 별도 프로세스 경계(GPL-3.0 격리)로 Quarkdown을 렌더링하고 미설치 시 `text/plain` 폴백과 안내를 표시합니다. ash는 샌드박스 iframe(NFR-H3)으로 결과를 표시합니다.
- 수용 기준:
  1. `# %% [markdown]` 아래 `# @markup: quarkdown` 메타데이터가 있는 셀을 파싱하면 `metadata["markup"] == "quarkdown"`이고, 다시 직렬화하면 원문과 바이트 단위로 같습니다(`test_fr_f14_parser_preserves_markup_metadata`).
  2. 커널 안에서 `darkpyonix.markdown(src, markup="quarkdown")`을 실행하면 `text/vnd.darkpyonix.quarkdown`과 `text/plain`이 포함된 `display_data`가 발행되고 `metadata.darkpyonix.markup == "quarkdown"`입니다. `markup`을 생략하면 기존과 같이 `text/markdown`만 발행됩니다(`test_fr_f14_markdown_emits_markup_mime_and_metadata`).
  3. `silent=True`와 `markup="quarkdown"`을 함께 주면 실시간 `output` 이벤트는 나가되 실행 기록에는 남지 않습니다(`test_fr_f14_quarkdown_silent_is_not_logged`).
  4. `python file.py`로 `darkpyonix.markdown(src, markup="quarkdown")`이 들어 있는 파일을 실행하면 표준 출력이 비어 있고 종료 코드 0이며, 커널 모듈은 표준 라이브러리만 import합니다(`test_fr_f14_quarkdown_is_noop_in_plain_python`).
  5. 알 수 없는 `markup="myst"`를 넘겨도 예외 없이 `text/vnd.darkpyonix.myst`와 `text/plain` 폴백을 발행합니다(`test_fr_f14_unknown_markup_falls_back_cleanly`).

## 7. 매니저 (M)

### FR-M1 HTTP API — `Done` (스트림 넘김 구현됨 #47, develop CI 실행 42320659374 통과)
매니저는 [api/manager.openapi.yaml](api/manager.openapi.yaml)의 경로를 모두, 그리고 그 경로만 냅니다. 이벤트 스트림은 SSE(`text/event-stream`)이고 SSE `id`는 커널의 `seq`입니다. `Last-Event-ID` 헤더나 `since` 쿼리로 이어 받습니다. OpenAPI에 `x-darkpyonix-handoff: kernel`로 표시한 연산(이벤트 스트림, WebSocket 동기화, 실행 대기)은 매니저가 인증·권한 검사만 하고 연결을 커널에 넘깁니다(FR-M6). 응답은 커널이 씁니다.
- 상태 메모 (2026-10-03): 사용자 결정 "스트림만 넘김"(INTENT D6)으로 이벤트 스트림의 응답 주체가 커널로 바뀌었고, 넘김 구현(#47)과 함께 모든 테스트가 통과했습니다.
- 테스트: Rust `test_nfr_m3_every_operation_answers_with_a_documented_status`, `test_nfr_m3_undocumented_methods_are_not_served`(`darkpyonix/manager/crates/dpx-server/tests/openapi.rs`), `test_fr_m1_events_stream_resumes_with_last_event_id`, `test_fr_m1_events_errors_and_keepalive`(`darkpyonix/manager/crates/dpx-server/tests/sse.rs`), 각 경로의 동작 테스트(`darkpyonix/manager/crates/dpx-server/tests/api.rs`). 파이썬 시제품 기준 `test_fr_m1_*`(`darkpyonix/manager/crates/dpx-server/tests/`에는 아직 없음, 후속 이슈)

### FR-M2 커널 시작은 멱등 — `Done`
`POST /kernels {path}`는 그 파일의 커널이 살아 있으면 그 커널을 `200`으로, 없으면 새로 띄워서 `201`로 돌려줍니다. 커널이 announce를 낼 때까지 최대 10초를 기다립니다.
- 시작한 프로세스의 pid와 announce의 pid는 같다고 가정하지 않습니다. Windows의 venv `python.exe`는 진짜 인터프리터를 자식으로 띄우고 기다리는 런처라서, 매니저가 띄운 pid와 커널이 알리는 `os.getpid()`가 다릅니다. announce의 pid가 띄운 pid와 다르면 매니저는 최대 2초 동안 띄운 프로세스가 스스로 끝나는지 봅니다. 끝나면(파일 잠금 경쟁에서 져서 종료 코드 3으로 끝남, FR-K3) 다른 커널이 이긴 것이므로 `launched`는 거짓입니다. 2초 뒤에도 살아 있으면 런처이고 그 자식이 커널이므로 `launched`는 참입니다. 어느 쪽이든 매니저는 띄운 프로세스를 죽이지 않습니다. 런처를 죽이면 job object 때문에 진짜 커널도 같이 죽습니다.
- 테스트: `test_fr_m2_start_kernel_is_idempotent`(Rust `darkpyonix/manager/crates/dpx-server/tests/api.rs`), Rust `fr_m2_start_kernel_is_idempotent_on_every_interpreter`, `fr_m2_start_timeout_when_no_announce`, `fr_m2_ensure_starts_the_interpreter_without_a_discovery_wait`, `fr_m2_ensure_attaches_to_a_live_kernel_unknown_to_the_cache`, `fr_m2_venv_launcher_pid_differs_from_kernel_pid`, `fr_m2_lost_start_race_is_not_launched`(`darkpyonix/manager/crates/dpx-kernel/tests/discovery_launch.rs`)

### FR-M3 임시 모드 수명 — `Done` (유휴 판정이 바뀜, 구현됨 #47, develop CI 실행 41936239905에서 Rust 테스트 통과 확인)
임시 매니저는 `127.0.0.1`의 임의 포트에 리슨합니다. 주소와 토큰은 자기를 띄운 프로세스에게 표준 출력 한 줄(JSON `{url, token, pid}`)로만 알리고 파일에 쓰지 않습니다(INTENT D4, FR-D2). HTTP 요청이 없는 상태가 `idle_timeout`(기본 120초) 동안 이어지면 스스로 끝납니다. 커널에 넘긴 스트림은 세지 않습니다. 매니저가 그 연결을 들고 있지 않고, 매니저가 끝나도 이어지기 때문입니다(INTENT D6). TLS·HTTP/2·터널로 퍼 나르는 스트림도 세지 않습니다(커널이 소유하고 `Handoff` 표시를 단 응답). 끝날 때 커널은 건드리지 않습니다.
- 테스트: `test_fr_m3_idle_counts_http_requests_only_not_handed_off_streams`(Rust `darkpyonix/manager/crates/dpx-server/tests/handoff.rs`), `test_fr_m3_ephemeral_manager_exits_when_idle_and_kernels_remain`(Rust `darkpyonix/manager/crates/dpx-server/tests/lifecycle.rs`), Rust `test_fr_m3_writes_no_registry_file`(`darkpyonix/manager/crates/dpx-server/tests/lifecycle.rs`), `test_fr_m3_url_and_token_are_printed_on_stdout`(`darkpyonix/manager/crates/darkpyonix/tests/cli.rs`와 `src/manager.rs`)

### FR-M4 전용 모드 — `Done`
`darkpyonix manager --dedicated`는 유휴 종료 없이 돌고, 설정한 호스트·포트에 리슨하고, 마스터 토큰과 공유 토큰으로 인증합니다. 토큰은 해시로만 `manager.db`(SQLite)에 저장합니다. 2025 비밀번호 로그인과 마스터·공유 토큰 재설정은 매니저 단위이고 전용 매니저가 맡습니다(FR-A4, 구현 대기 #48). 커널 접근 토큰(FR-A6)은 매니저가 아니라 커널에 묶입니다.
- 테스트: Rust `test_fr_m4_dedicated_manager_never_idles_and_requires_token`(`darkpyonix/manager/crates/dpx-server/tests/lifecycle.rs`), `test_fr_m4_shares_are_stored_hashed_and_survive_restart`(`darkpyonix/manager/crates/dpx-server/tests/api.rs`)

### FR-M5 매니저 여러 개 공존 — `Done`
같은 사용자의 매니저 여러 개가 같은 커널에 동시에 붙을 수 있고, 각자 같은 이벤트를 받습니다.
- 테스트: `test_fr_m5_two_managers_share_one_kernel`, Rust `fr_m5_two_managers_share_one_kernel`, `fr_m5_reconnects_on_demand_after_kernel_restart`(`darkpyonix/manager/crates/dpx-kernel/tests/dkp_fake_kernel.rs`)

### FR-M6 오래 열린 스트림은 커널에 넘김 — `Done` (사용자 결정 2026-10-03, 구현됨 #47, POSIX `fd`와 Windows `share`, Windows 종단 시험 통과: CI 실행 42115113942)
INTENT D6, PROTOCOL §3.7. 사용자 결정: "스트림만 넘김". 매니저는 이벤트 스트림(`GET /api/kernels/{kernel_id}/events`), WebSocket 동기화(`GET /api/ws/kernels/{kernel_id}`), 실행 대기(`GET /api/kernels/{kernel_id}/runs/{run_ref}/wait`)를 인증하고 권한을 검사한 뒤 연결을 커널에 넘깁니다. 이미 읽은 요청 바이트와 `{capabilities, client_id, user, nickname, share_id}`를 함께 보냅니다(FR-A3). 나머지 REST 호출은 매니저가 DKP/1 요청으로 처리합니다.
- POSIX 날 소켓: 커널의 제어 채널인 유닉스 도메인 소켓(announce의 `control`, FR-A1)으로 `SCM_RIGHTS`. 넘긴 뒤 매니저는 자기 FD를 닫습니다.
- Windows 날 소켓: `WSADuplicateSocketW`로 만든 `WSAPROTOCOL_INFOW`를 제어 파이프 위 `adopt`의 `share`로 보냅니다.
- TLS, HTTP/2, P2P 터널: 소켓 쌍의 한쪽을 넘기고 바이트를 퍼 나릅니다. 본문은 바꾸지 않습니다. 이런 스트림은 매니저와 함께 끝납니다.
- 공유를 지우거나 그 타입의 토큰을 다시 만들면 `streams.close {share_id}`를 보냅니다.
- 인증이나 권한에서 실패한 요청은 넘기지 않고 매니저가 `401`/`403`/`404`로 답합니다.
- 수용 기준:
  - 평문 HTTP로 연 이벤트 스트림이 넘겨진 뒤 매니저를 `SIGKILL`로 죽여도, 다음 출력 이벤트가 같은 연결로 옵니다.
  - TLS(전용 모드)로 연 이벤트 스트림은 넘겨진 뒤에도 이벤트가 오고, 매니저가 끝나면 함께 끝납니다.
  - 틀린 토큰의 스트림 요청은 커널에 닿지 않고 `401`입니다.
  - 공유를 지우면 그 공유 토큰으로 연 스트림이 1초 안에 닫히고, 마스터 토큰으로 연 스트림은 남습니다.
- 테스트(Rust): `test_fr_m6_plain_stream_survives_manager_kill`(`darkpyonix/manager/crates/darkpyonix/tests/handoff.rs`, 진짜 매니저 프로세스와 파이썬 커널), `test_fr_m6_wait_over_http2_is_pumped_to_the_kernel`(TLS·HTTP/2·터널의 `wait`도 소켓 쌍으로 커널에 넘김), `test_fr_m1_get_run_is_a_rest_call_even_with_handoff`(`getRun`은 스트림이 아니라 `runs.get` 호출), `test_fr_m6_plain_stream_is_handed_off_and_survives_the_manager`, `test_fr_m6_tls_http2_stream_is_pumped_and_ends_with_manager`(h2c로 같은 경로를 탐), `test_fr_m6_unauthenticated_stream_never_reaches_kernel`, `test_fr_m6_revoking_a_share_closes_its_streams`, `test_fr_m6_wait_is_handed_off_with_its_run_ref`(`darkpyonix/manager/crates/dpx-server/tests/handoff.rs`), `dkp.rs`의 `test_pr_5_adopt_sends_the_frame_then_the_descriptor`
- 상태 메모: 평문 TCP는 hyper가 읽기 전에 요청 머리를 `peek`해서 검사하고(`handoff::intercept`), 통과하면 머리를 읽어 치우고 소켓을 `SCM_RIGHTS`로 넘긴 뒤 자기 복사본을 닫습니다. 검사에 실패하면 hyper에 그대로 넘겨 평소의 `401`/`403`/`404`/`400`이 나갑니다. 커널에는 토큰을 뺀 요청을 다시 만들어 보냅니다. Windows는 `WSADuplicateSocketW`로 만든 정보를 제어 파이프 위 `share`로 보내며, 윈도우 러너에서 진짜 매니저와 파이썬 커널로 `test_fr_m6_plain_stream_survives_manager_kill`이 통과한다(이슈 #121). TLS 위 WebSocket은 가짜 커널(`dpx-server/tests/ws_tls.rs`)과 실제 커널(`darkpyonix/tests/ws_tls_real.rs`) 모두 Unix와 Windows에서 시험한다(#49).

### FR-M7 매니저 서비스 등록 — `Done` (INTENT D26, 리더 결정 2026-11-25, #163, CI run 45547951080: Service test macOS·Ubuntu·Windows)
`darkpyonix service install --dedicated [--host H] [--port P]`는 전용 매니저(FR-M4)를 사용자 서비스로 등록하고 켭니다. 관리자 권한은 쓰지 않습니다. ember-node가 첫 실행에서 부르지만, 사람이 직접 불러도 같습니다.
- 등록 방식: macOS는 `~/Library/LaunchAgents/dev.darkpyonix.manager.plist`(launchd 사용자 에이전트, `KeepAlive`), Linux는 `~/.config/systemd/user/darkpyonix-manager.service`(`systemd --user`, `Restart=on-failure`), Windows는 로그온 때 시작하는 사용자 예약 작업 `DarkPyonix Manager`. 서비스는 설치된 바이너리의 절대 경로를 실행하고, 환경으로 `DARKPYONIX_HOME`을 줍니다.
- 키퍼(FR-M11)는 서비스가 멈춰도 살아 있어야 합니다. launchd 등록은 `AbandonProcessGroup`을 `true`로, systemd 등록은 `KillMode=process`로 두고, Windows 작업이 띄운 매니저는 키퍼를 작업의 잡 밖에서 띄웁니다(INTENT D28). 수용 기준: 등록 단위 파일에 그 값이 있고, 서비스를 멈춘 뒤 그 서비스가 띄운 키퍼가 살아 있습니다. 테스트(계획): `test_fr_m7_service_unit_leaves_terminal_keepers_running`, `test_fr_m11_keeper_survives_the_manager_and_its_service`.
- 마스터 토큰은 `install`이 만들어 `$DARKPYONIX_HOME/manager-token`(0600, Windows는 사용자 전용 ACL)에 두고, 서비스는 그 파일에서 읽습니다. 등록 단위 파일에는 토큰을 쓰지 않습니다.
- 서비스는 `<바이너리> manager --dedicated --host H --port P --token-file $DARKPYONIX_HOME/manager-token`을 실행합니다. `--token-file`은 첫 줄을 마스터 토큰으로 쓰고(`DARKPYONIX_MANAGER_TOKEN`보다 앞섬), 파일이 없거나 비었으면 매니저가 시작하지 않고 종료 코드 1입니다. `--host`의 기본은 `127.0.0.1`입니다. `--port`를 주지 않으면 `install`이 그때 빈 포트 하나를 골라 등록에 적으므로, 서비스가 다시 떠도 주소가 같습니다.
- 표준 출력에 FR-M3과 같은 한 줄 `{url, token, pid}`를 한 번 씁니다. 매니저가 `/health`에 답할 때까지 기다린 뒤에 씁니다. 이미 등록돼 있으면 등록을 바꾸지 않고 같은 줄을 씁니다(멱등).
- `darkpyonix service uninstall`은 서비스를 멈추고 등록을 지웁니다. 토큰 파일과 `manager.db`는 남깁니다. `darkpyonix service status`는 `{installed, running, url, pid}`를 씁니다.
- 수용 기준: 등록 단위 파일의 내용(실행 경로, 인자, 재시작 정책, 토큰이 없음)을 시험 디렉터리에 써서 확인하고, 각 OS의 CI 러너에서 진짜 등록·`/health`·`uninstall`까지 한 번 돌립니다.
- 테스트(계획): `test_fr_m7_service_unit_runs_the_dedicated_manager_without_the_token`, `test_fr_m7_install_prints_the_manager_line_once_and_is_idempotent`, `test_fr_m7_token_file_is_0600`, `test_fr_m7_token_file_sets_the_master_token`, `test_fr_m7_install_without_port_keeps_one_port`, `test_fr_m7_uninstall_removes_the_registration_and_keeps_the_token`

### FR-M8 에디터 서버 설치 — `Done` (INTENT D27, 리더 결정 2026-11-25, #162, CI run 45543434138)
매니저는 VS Code 서버 런타임 셋을 다룹니다: `ose`(기본, Ember의 Code-OSS 빌드), `vsc`(사용자의 Microsoft VS Code), `script`(Ember 설정의 Manual Script가 설치한 서버). 어느 것을 쓸지와 프리셋은 Ember의 메인 서버 설정과 노드별 상속 설정이 정하고(INTENT D27, Ember D56), 노드가 이 명령과 FR-M10의 `presets`로 넘깁니다. Ember 에디터 UI는 Ember 클라이언트에 있고 여기서 다루지 않습니다.
- `darkpyonix editor install --runtime ose --release <태그>`: `<릴리스 주소>/<태그>/dpx-ose-<판>-<대상>.tar.gz`와 같은 릴리스의 `SHA256SUMS`를 받아 확인하고 `$DARKPYONIX_HOME/editor/ose/<태그>/`에 풉니다. 릴리스 주소는 기본 `https://github.com/DarkPyonix/darkpyonix-ember/releases/download`이고 `DARKPYONIX_EDITOR_RELEASES`로 바꿉니다(시험은 `file://`). 대상 이름은 OSE의 것(`darwin-arm64`, `darwin-x64`, `linux-x64`, `linux-arm64`, `windows-x64`)입니다. 판은 노드가 넘깁니다(Ember D50). 매니저는 태그를 고르지 않습니다.
  - 풀어 둔 `product.json`의 `commit`과 `version`을 기록합니다.
  - 체크섬이 다르거나 내려받기·풀기가 실패하면 아무것도 남기지 않고 설정도 바꾸지 않으며, 종료 코드 1과 이유를 냅니다.
  - 이미 받은 태그면 다시 받지 않습니다. 새 태그가 설치되면 돌고 있지 않은 옛 태그 디렉터리를 지웁니다.
- `darkpyonix editor install --runtime vsc --accept-server-license-terms [--code <경로>]`: 아무것도 내려받지 않습니다. Microsoft VS Code Server 라이선스는 사용자가 받아들여야 하므로, 이 플래그가 없으면 라이선스 주소(`https://code.visualstudio.com/license/server`)를 보여 주고 종료 코드 2로 끝납니다. 플래그를 주면 그 사실을 설정에 기록하고, 그때만 매니저가 `code serve-web`에 `--accept-server-license-terms`를 넘깁니다. `code`를 주어진 경로나 PATH에서 찾아 `code --version`과 `code serve-web --help`가 되는지 확인하고 경로와 판을 기록합니다. 찾지 못하면 종료 코드 1과 이유를 냅니다. `code serve-web`이 처음 켤 때 Microsoft에서 서버를 받는 것은 사용자의 도구가 하는 일입니다.
- `darkpyonix editor install --runtime script --script <파일>` (Ember 설정의 Manual Script): 그 파일을 사용자 권한으로 한 번 실행합니다(Unix는 `sh <파일>`, Windows는 `powershell -NoProfile -File <파일>`). 환경으로 `DARKPYONIX_EDITOR_DIR=$DARKPYONIX_HOME/editor/script/`(설치할 곳)를 줍니다. 표준 출력의 마지막 줄은 JSON `{"program": "<절대 경로>", "args": [..], "version"?: "..", "commit"?: ".."}`이어야 하고, 그 서버는 `serve-web`과 같은 플래그(`--without-connection-token`, `--socket-path`, `--server-base-path`, `--server-data-dir`)를 받아야 합니다. 매니저는 그 명령을 기록하고, 띄울 때 `args` 뒤에 그 플래그를 붙입니다. 스크립트가 0이 아닌 코드로 끝나거나 마지막 줄이 그 모양이 아니거나 `program`이 실행 파일이 아니면 종료 코드 1이고 설정은 바뀌지 않습니다. 스크립트는 CLI로만 받고, HTTP API로는 받지 않습니다.
- `script`가 설치한 서버의 확장 서명 확인은 매니저가 바꾸지 않습니다(리더 결정 2026-11-25). Code-OSS 서버라면 스크립트가 적어 낸 `program`이 받은 `--server-data-dir` 아래 `data/Machine/settings.json`과 `data/User/settings.json`에 `"extensions.verifySignature": false`를 두고 서버를 띄우는 감싸개여야 합니다(FR-M10의 `ose`와 같은 설정).
- Ember 설정의 종류와의 대응: Code OSE → `ose`, VS Code → `vsc`, Manual Script → `script`.
- `darkpyonix editor use ose|vsc|script`(VS Code 창의 기본 런타임), `darkpyonix editor autostart on|off`(기본 켜짐), `darkpyonix editor status`(설치된 런타임, 판, 커밋, 상태를 JSON으로).
- 설정은 `$DARKPYONIX_HOME/editor.toml`에 둡니다.
- 설치는 CLI로만 합니다. HTTP API로는 아무것도 내려받지 않습니다.
- 테스트(계획): `test_fr_m8_ose_install_checks_the_sum_and_records_the_commit`, `test_fr_m8_a_bad_sum_leaves_nothing_behind`, `test_fr_m8_the_same_tag_is_not_downloaded_twice`, `test_fr_m8_vsc_records_the_users_code_and_downloads_nothing`, `test_fr_m8_vsc_without_code_is_an_error`, `test_fr_m8_vsc_needs_the_license_flag`, `test_fr_m8_script_records_the_server_it_prints`, `test_fr_m8_a_failing_script_changes_nothing`

### FR-M9 에디터 서버 수명과 서빙 — `Done` (INTENT D27, 리더 결정 2026-11-25, #162, CI run 45543434138)
- **자동 시작.** 전용 매니저(FR-M4)는 시작할 때 설치되고 자동 시작이 켜진 런타임마다 에디터 서버 하나를 자식 프로세스로 띄웁니다. 임시 매니저(FR-M3)는 띄우지 않습니다.
- **인자.** `--without-connection-token --socket-path $DARKPYONIX_HOME/editor/sockets/<런타임>.sock --server-base-path /ide/<런타임>/ --server-data-dir $DARKPYONIX_HOME/editor/data/<런타임>`, OSE는 `--accept-server-license-terms`를 더합니다. `sockets/`는 0700으로 만든 뒤에 띄우고, 남은 소켓 파일은 지웁니다. 소켓 경로가 유닉스 도메인 소켓 경로 한도(100바이트)를 넘으면 `$TMPDIR/darkpyonix-<uid>-<런타임 홈 경로의 sha256 앞 12자>/<런타임>.sock`(0700, 자기 소유인지 확인)을 대신 씁니다. `$TMPDIR`가 길어 이 경로도 한도를 넘으면 `$TMPDIR` 대신 `/tmp`를 씁니다. 같은 데이터 디렉터리를 쓰므로 확장은 런타임마다 한 번 설치됩니다.
- **환경 (#176, 구현됨, CI 확인 대기).** 에디터 서버와 그 CLI 호출(확장 설치 등)은 매니저의 환경을 물려받되, 이름이 `DARKPYONIX_`로 시작하고 `TOKEN`, `SECRET`, `PASSWORD`를 담거나 `_KEY`로 끝나는 변수는 지웁니다(`DARKPYONIX_MANAGER_TOKEN` 등). 에디터 서버는 터미널을 열므로 거기서 매니저의 비밀이 보이면 안 됩니다. 그 밖의 변수(`HTTPS_PROXY`, `NO_PROXY`, 사용자 자신의 토큰)는 그대로 갑니다. 프록시는 이것으로 에디터 서버에 닿습니다(Ember FR-W4). 테스트: `test_fr_m9_editor_does_not_inherit_the_managers_secrets`(`dpx-server/tests/editor.rs`), `test_fr_m9_manager_secret_names`(`dpx-server/src/editor.rs`).
- **감독.** 에디터 서버가 끝나면 1초부터 두 배씩 최대 60초까지 기다려 다시 띄웁니다. 매니저가 끝나면(정상 종료와 SIGTERM) 에디터 서버도 끝냅니다.
- **서빙.** 매니저는 `/ide/<런타임>/` 아래의 HTTP와 WebSocket을 그 소켓으로 프록시합니다(접두어를 떼지 않음, `Host` 보존, Upgrade 뒤 바이트 잇기). 이 경로는 `/docs/`처럼 OpenAPI 계약 밖입니다.
- **인증.** 다음 중 하나가 있어야 합니다. 없으면 `401`이고 요청은 에디터 서버에 닿지 않습니다.
  - 마스터 토큰 `Authorization: Bearer`. 공유 토큰은 통하지 않습니다. 에디터 서버는 터미널과 기계의 파일 전체를 열므로 노트북 하나의 공유로 줄 수 없습니다.
  - *[leader 승인] (darkpyonix leader, 2026-12-27, darkpyonix#199)* 쿠키 `dpx-editor-<포트>=<표>`: 그 런타임에 대해 살아 있는 실행 표(FR-M10). `<포트>`는 요청의 `Host`에 적힌 포트입니다. `Host`에 포트가 없으면 이름은 `dpx-editor`입니다. 쿠키는 포트를 구분하지 않으므로, 쿠키를 함께 쓰는 두 창이 같은 호스트의 다른 포트에서 매니저 둘을 열면 이름이 하나일 때 나중 표가 먼저 표를 덮습니다(Ember의 Windows 창, #199).
  - 이름이 `dpx-editor`이거나 `dpx-editor-`로 시작하는 쿠키는 에디터 서버로 보내지 않습니다. 다른 매니저의 표일 수도 있기 때문입니다.
  - 질의 `?dpx-ticket=<표>`: 그 질의만 뺀 같은 주소로 `302`하면서 `Set-Cookie: <위의 쿠키 이름>=<표>; HttpOnly; SameSite=Strict; Path=/ide/<런타임>/`를 줍니다. 다른 질의는 그대로 둡니다.
- **표 수명.** 256비트 무작위이고 매니저 메모리에만 있습니다. 한 번도 쓰지 않은 표는 5분 뒤, 쓴 표는 마지막 사용 뒤 12시간 뒤 사라집니다. 그 런타임의 `stop`과 매니저 재시작에 모두 사라집니다. 표는 로그에 쓰지 않습니다.
- **Windows: 루프백 포트와 연결 토큰** (`Done`, 리더 결정 2026-11-25, #170, PR #171, CI run 45939057214). Windows에는 0700 디렉터리의 유닉스 소켓이 없으므로, 매니저는 에디터 서버를 `--host 127.0.0.1 --port <빈 포트> --connection-token-file %DARKPYONIX_HOME%\editor\tokens\<런타임>.token --server-base-path /ide/<런타임>/ --server-data-dir …`로 띄웁니다(`--without-connection-token`과 `--socket-path`는 쓰지 않음). 포트는 띄울 때마다 매니저가 고릅니다.
  - 토큰은 띄울 때마다 새로 만드는 256비트 무작위 16진수이고, 파일은 사용자 전용 ACL(상속 끊음, 현재 사용자에게만 전체 권한, `icacls`로 확인)입니다. 토큰은 명령줄 인자에 나타나지 않습니다.
  - 매니저의 프록시는 그 포트로 보내는 모든 요청(Upgrade 포함)에 `Cookie: vscode-tkn=<토큰>`을 더합니다. 서버는 질의 `tkn` 또는 쿠키 `vscode-tkn`으로 토큰을 확인합니다(OSE 1.139.1 `server-main.js`). 브라우저가 보낸 `vscode-tkn` 쿠키는 지우고 매니저의 것으로 바꿉니다. `/ide/<런타임>/`의 인증(위)은 그대로이고, 토큰은 브라우저에 가지 않습니다.
  - 다른 로컬 사용자는 그 포트에 닿을 수 있지만 토큰 없이는 서버가 답하지 않습니다.
  - 서버 프로세스 트리는 매니저와 함께 끝납니다. Windows의 런처는 `.cmd`이고 실제 서버(node)는 매니저의 손자이므로, 직접 자식만 죽이면 손자가 남아 매니저에게서 물려받은 핸들(매니저의 표준 출력 포함)을 계속 쥡니다. 그래서 매니저는 서버를 일시 정지 상태로 띄워 "마지막 핸들이 닫히면 안의 프로세스를 모두 죽이는" job object에 넣은 뒤 재개합니다. 중지, 재시작, 정상 종료뿐 아니라 매니저 프로세스가 죽어도 트리 전체가 끝납니다(CI run 45566280026에서 손자로 남은 가짜 에디터가 단계의 출력 파이프를 쥐어 6시간 동안 멈춘 뒤 추가).
  - **이름 있는 파이프를 쓰지 않는 이유(2026-11-25 실측, CI run 45564105243, windows-latest, Ember run 45547623834의 `dpx-ose-1.139.1-windows-x64`).** OSE는 `--socket-path \\.\pipe\<이름>`으로 파이프에 묶이고 HTTP에 답합니다(`HTTP/1.1 200 OK`). 그러나 Node(libuv)가 만든 파이프의 DACL은 `Everyone: Read, Synchronize`, `NT AUTHORITY\ANONYMOUS LOGON: Read, Synchronize`, `SYSTEM`과 `Administrators`: 전체 권한이어서 사용자 전용이 아니고, Node는 파이프의 보안 서술자를 정하는 방법을 주지 않으므로 매니저가 좁힐 수 없습니다.
  - 테스트(`test-editor-windows.yml` "Editor Windows test", windows-latest, CI run 45939057214에서 여섯 개 모두 통과, 실제 OSE 1.139.1이 매니저를 거쳐 `/ide/ose/`에 200과 workbench를 답하고 토큰 쿠키는 브라우저에 가지 않음): `test_fr_m9_windows_editor_listens_on_loopback_with_a_token_file`, `test_fr_m9_windows_token_file_is_user_only`(icacls 출력에 현재 사용자만), `test_fr_m9_windows_token_is_not_in_the_command_line`, `test_fr_m9_windows_proxy_sends_the_token_cookie`, `test_fr_m9_windows_stop_ends_the_whole_server_tree`, `test_fr_m9_windows_server_tree_ends_when_the_manager_dies`(매니저의 런타임을 정상 종료 없이 버림).
- 테스트(계획, 가짜 에디터 서버가 인자를 기록하고 `--socket-path`에서 HTTP와 WebSocket으로 답함): `test_fr_m9_dedicated_manager_starts_the_editor_with_its_socket_and_no_token`, `test_fr_m9_socket_directory_is_0700`, `test_fr_m9_ephemeral_manager_starts_no_editor`, `test_fr_m9_a_crashed_editor_is_restarted`, `test_fr_m9_the_editor_ends_with_the_manager`, `test_fr_m9_unauthenticated_request_never_reaches_the_editor`, `test_fr_m9_a_share_token_does_not_open_the_editor`, `test_fr_m9_a_long_home_puts_the_socket_in_a_private_temp_dir`, `test_fr_m9_bearer_request_and_websocket_are_proxied`, `test_fr_m9_ticket_query_redirects_once_and_sets_the_cookie`, `test_fr_m9_ticket_is_scoped_to_its_runtime`, `test_fr_m9_unused_ticket_expires`, `test_fr_m9_stop_revokes_the_tickets`
- 테스트(#199, 아직 컴파일하지 않음): `test_fr_m9_two_managers_tickets_in_one_browser`, `test_fr_m9_the_ticket_cookie_is_named_after_the_port`

### FR-M10 에디터 제어 API — `Done` (INTENT D27, 리더 결정 2026-11-25, #162, #165, #168, CI run 45561769528, OSE 1.139.1 라이브 점검 2026-11-25)

> **`vsc`도 `Done`(#172, #173):** `vsc`의 확장 설치, 프리셋 확장(`darkpyonix.presets`), VSIX 설치는 아래 "`vsc`의 확장 CLI"대로 #173에서 고쳤고, CI run 47454444225의 Editor VSC test가 실제 `code serve-web`(VS Code 커밋 `fd90a6de`)으로 확인했습니다: `PUT /api/editor/vsix/{sha256}` 201, `PUT presets` 200, 받아 둔 서버의 `--list-extensions`에 `darkpyonix.presets@1.0.0`, `darkpyonix.vscode-darkpyonix-theme@0.0.2`, `redhat.vscode-yaml@2.0.0`. 2026-11-25의 `Done`은 OSE만 실측했고, 그때 `vsc`는 `code serve-web --install-extension`을 불러 실제로는 설치되지 않았습니다(2026-12-03 실측).
마스터 토큰으로만 인증합니다(FR-M9와 같은 이유). 공유 토큰은 `403`입니다. `docs/api/manager.openapi.yaml`에 구현과 같은 변경으로 더합니다(NFR-M3).
- `GET /api/editor` → `{runtimes: [{runtime, version, commit, state, path, reason?}], default_runtime, autostart}`. `state`는 `running`, `starting`, `stopped`, `failed`. `path`는 `/ide/<런타임>/`. 설치된 것이 없으면 빈 목록입니다. 소켓 경로는 알려 주지 않습니다.
- `POST /api/editor/{runtime}/launch` → `{ticket, path, commit, version}`. 멱등하게 에디터 서버를 켜고 소켓이 답할 때까지(최대 30초) 기다린 뒤 새 실행 표를 냅니다. 설치되지 않았으면 `409`와 이유, 30초 안에 답하지 않으면 `503`.
- `POST /api/editor/{runtime}/stop` → `204`. 에디터 서버를 끄고 그 런타임의 표를 모두 지웁니다. 다음 `launch`나 매니저 재시작까지 다시 띄우지 않습니다.
- `POST /api/editor/{runtime}/extensions {id, version?, vsix?}` → `{installed: true}`. 그 런타임의 CLI로 같은 `--server-data-dir`에 확장을 설치합니다. 갤러리는 런타임의 것입니다: OSE는 Open VSX(Ember E4), VSC는 Microsoft 마켓플레이스, `script`는 그 서버의 설정. *[리더 결정 2026-11-30, #172, INTENT D27]* `vsc`도 설치합니다(전에는 `409`). `vsix`(SHA-256 16진수 64자)를 주면 갤러리 대신 아래 `PUT /api/editor/vsix/{sha256}`로 받아 둔 VSIX 파일을 `--install-extension <파일> --force`로 설치합니다. 받아 둔 것이 없으면 `422`(`vsix_missing`)입니다. 설치가 실패하면 `422`와 CLI의 출력.
- *[리더 결정 2026-11-30, #172]* `PUT /api/editor/vsix/{sha256}` (본문은 VSIX 파일 바이트, `application/octet-stream`, 최대 64 MiB) → 새로 받으면 `201`, 이미 있으면 `204`. 갤러리에 없는 확장(DarkPyonix 테마 `DarkPyonix.vscode-darkpyonix-theme`)을 노드가 메인 서버에서 받아 넘깁니다. 매니저는 본문의 SHA-256이 경로의 값과 같은지 확인하고(다르면 `400` `vsix_hash_mismatch`), `DARKPYONIX_HOME/editor/vsix/<sha256>.vsix`에 0600으로 원자적으로 씁니다(임시 파일 뒤 이름 바꾸기). 런타임과 무관하고, 같은 파일은 한 번만 받습니다. 64 MiB를 넘으면 `413`(`payload_too_large`)입니다. 마지막 프리셋이 가리키지 않는 VSIX는 다음 `PUT presets` 뒤에 지웁니다.
- **OSE의 확장 서명 확인.** Code-OSS에는 Microsoft 마켓플레이스 서명 확인기(`@vscode/vsce-sign`, Microsoft 빌드 전용)가 없어서, 확인을 켠 채로는 모든 확장 설치가 `SignatureVerificationInternal`로 실패합니다(2026-11-25 실측, Ember #1127 라이브 점검). 그래서 매니저는 `ose` 런타임에 한해 서버를 띄우기 전과 CLI를 부르기 전에 `<server-data-dir>/data/Machine/settings.json`(돌고 있는 서버가 읽음)과 `<server-data-dir>/data/User/settings.json`(서버 CLI `--install-extension`이 읽음)에 `"extensions.verifySignature": false`를 둡니다. Ember의 `ember/ose/smoke.sh`와 같습니다. 파일에 있던 다른 키는 그대로 둡니다. 대신 믿는 근거는 출처와 고정입니다: OSE 확장은 Open VSX에서만 받고, OSE 빌드 자체는 릴리스의 `SHA256SUMS`로 고정합니다(FR-M8). 확장은 노드가 판을 주면 그 판으로 고정되고, 판을 주지 않으면 Open VSX의 최신 판입니다(확장 파일의 해시는 고정하지 않음). `vsc`(Microsoft VS Code)는 자기 확인기가 있으므로 건드리지 않습니다. `script` 런타임도 건드리지 않습니다: 그 서버가 Code-OSS라면 서명 확인을 끄는 일은 스크립트의 몫입니다(리더 결정 2026-11-25, FR-M8).
- `DELETE /api/editor/{runtime}/extensions/{id}` → `204`. 그 런타임의 CLI(`--uninstall-extension`)로 같은 `--server-data-dir`에서 확장을 지웁니다. 설치되어 있지 않으면 아무것도 하지 않고 `204`입니다. 설치되지 않은 런타임은 `409`이고, 매니저가 만드는 `darkpyonix.presets`도 `409`입니다(프리셋을 바꾸려면 `PUT presets`). CLI가 실패하면 `422`와 CLI의 출력. 마지막 프리셋 목록에 있는 확장은 다음 `PUT presets`에서 다시 설치되므로, 노드는 프리셋에서도 뺍니다.
- `PUT /api/editor/{runtime}/presets {extensions: [{id, version?, vsix?}], theme?, settings?}` → 적용한 상태. 노드가 Ember 설정(메인 서버 설정을 상속해 고친 노드 설정)의 최종값을 넘깁니다. 매니저는 목록의 확장 중 설치되지 않은 것만 설치하고(다른 확장은 지우지 않음), `theme`(`workbench.colorTheme`)와 `settings`(설정 키와 값)를 그 런타임의 기본값으로 둡니다. 기본값은 매니저가 만드는 로컬 확장 `darkpyonix.presets`의 `contributes.configurationDefaults`로 둡니다. 매니저는 이 확장을 VSIX로 묶어 그 런타임의 CLI로 `--install-extension <vsix> --force`(같은 `--server-data-dir`) 설치합니다. 서버는 확장 디렉터리의 `extensions.json`에 등록된 확장만 읽으므로, 폴더만 써 두면 읽히지 않습니다(2026-11-25 실측). 기본값이 비면 `--uninstall-extension darkpyonix.presets`로 지웁니다. 사용자가 고친 설정이 이 기본값보다 앞섭니다. 받은 프리셋은 `DARKPYONIX_HOME/editor/presets/<런타임>.json`에 기록하고, 바뀌었으면 돌고 있는 서버를 다시 띄웁니다. 확장 하나라도 실패하면 `422`와 실패한 확장의 출력이고, 성공한 것은 남습니다. `vsix`가 있는 확장은 받아 둔 VSIX로 설치하고, 판이 같은 VSIX가 이미 설치되어 있으면 다시 설치하지 않습니다(설치된 판과 VSIX의 `package.json` 판을 비교). `vsc`도 `ose`와 같은 방식입니다(리더 결정 2026-11-30, #172). *실측(2026-11-25, Ember em-train-25 run 45547623834의 `dpx-ose-1.139.1-darwin-arm64`):* 등록된 `darkpyonix.presets`의 `configurationDefaults`가 `workbench.colorTheme`을 `Default Light Modern`으로 바꿉니다(워크벤치 클래스 `vs`, 배경 `rgb(248, 248, 248)`). 폴더만 쓴 확장은 읽히지 않아 테마가 그대로였습니다.
- `GET /api/editor`의 각 런타임에 `presets`(마지막으로 적용한 `{extensions, theme, settings}`)를 더합니다.
- **`vsc`의 확장 CLI.** *[리더 결정 2026-12-03, #172, INTENT D27]* `code serve-web`에는 확장 CLI가 없으므로(2026-12-03 실측, VS Code CLI 1.149.0) 위의 "그 런타임의 CLI"는 `vsc`에서 `serve-web`이 받아 둔 웹 서버의 `bin/code-server`(Windows는 `code-server.cmd`)입니다. 매니저는 `code serve-web`을 `--cli-data-dir <DARKPYONIX_HOME>/editor/vsc-cli`와 `--commit-id <커밋>`(`darkpyonix editor install --runtime vsc`가 `code --version`에서 읽은 커밋)으로 띄웁니다. 사용자의 `code`가 그 커밋의 서버를 `<cli-data-dir>/serve-web/<커밋>/`에 받아 두고(VS Code CLI가 받고 확인함), 매니저는 그 `bin/code-server`를 `--server-data-dir`와 함께 실행할 뿐 서버를 직접 내려받지 않습니다. `serve-web`은 첫 요청에서 서버를 받으므로, 매니저는 `vsc`가 응답하기 시작하면 `/ide/vsc/`에 요청 하나를 보냅니다. 받아 둔 서버가 아직 없을 때 `vsc`가 돌고 있거나 시작 중이면 매니저는 요청을 다시 보내며 최대 120초 기다리고(서버가 다운로드가 끝날 때까지 답을 잡고 있어도 120초를 넘기지 않음), 멈춰 있거나 시간이 지나면 `409`(`editor_server_missing`, 이유를 담음)입니다. 노드는 `POST /api/editor/vsc/launch` 뒤에 다시 보냅니다. `darkpyonix editor install --runtime vsc`는 `code --version`에서 커밋(둘째 줄, 또는 독립 CLI의 `(commit <커밋>)`)을 읽지 못하면 설치하지 않습니다.
- 테스트(계획): `test_fr_m10_editor_lists_installed_runtimes_without_the_socket`, `test_fr_m10_launch_is_idempotent_and_returns_a_fresh_ticket`, `test_fr_m10_launch_of_an_uninstalled_runtime_is_409`, `test_fr_m10_stop_ends_the_editor_until_the_next_launch`, `test_fr_m10_extensions_use_the_runtimes_data_dir`, `test_fr_m10_extension_delete_uninstalls_from_the_data_dir`, `test_fr_m10_extension_delete_refuses_the_presets_extension`, `test_fr_m10_presets_install_only_missing_extensions`, `test_fr_m10_presets_put_the_theme_in_configuration_defaults`, `test_fr_m10_presets_extension_is_installed_through_the_cli`, `test_fr_m10_ose_turns_off_extension_signature_checks`, `test_fr_m10_presets_are_listed_as_applied`, `test_fr_m10_vsc_installs_the_extension_set` (`vsc`에 `PUT presets {extensions:[{id:"DarkPyonix.vscode-darkpyonix-theme", vsix}], theme:"DarkPyonix Dark"}`가 `200`이고 그 데이터 디렉터리의 `--list-extensions`에 테마가 있음), `test_fr_m10_vsix_upload_checks_the_hash_and_is_stored_once`, `test_fr_m10_an_extension_naming_a_missing_vsix_is_422`, `test_fr_m10_a_vsix_over_the_limit_is_413`, `test_fr_m10_vsc_runs_the_fetched_server_cli_not_serve_web`, `test_fr_m10_vsc_without_its_fetched_server_is_409` (`dpx-server/tests/editor.rs`; 가짜 `code`는 `serve-web` 뒤의 확장 플래그를 거절), `test_fr_m10_vsc_install_reads_the_commit_of_the_standalone_cli` (`darkpyonix/tests/editor_cli.rs`). CI의 라이브 점검: 실제 `code serve-web`(VS Code CLI)으로 `PUT presets {extensions:[{id:"DarkPyonix.vscode-darkpyonix-theme", vsix}], theme:"DarkPyonix Dark"}`가 `200`이고 받아 둔 서버의 `--list-extensions`에 테마가 있음.

### FR-M11 영구 터미널 키퍼 — `Done` (INTENT D28, #174, Ember #1238; CI 실행 47454444225, 48210527991, 48220714030)
터미널 하나는 키퍼 프로세스 하나입니다. 키퍼는 `darkpyonix` 패키지의 비공개 모듈(`darkpyonix/kernel/_term_keeper.py`, 표준 라이브러리만, 파이썬 3.8+)이고, `import darkpyonix`는 이 모듈을 불러오지 않습니다.
- **만들기.** `darkpyonix term new [--cwd D] [--size RxC] [--project P] [--tag k=v]... [--env K=V]... [-- argv...]`가 키퍼를 매니저와 상관없는 프로세스로 띄우고(POSIX `setsid`, Windows `DETACHED_PROCESS`와 `CREATE_BREAKAWAY_FROM_JOB`; 부르는 쪽의 잡이 빠져나가기를 막으면 `CREATE_BREAKAWAY_FROM_JOB` 없이 띄웁니다. 그때 키퍼는 부른 프로세스보다 오래 살지만 그 잡이 끝나면 함께 끝납니다), 키퍼가 첫 announce를 보내면 그 announce를 JSON 한 줄로 쓰고 종료 코드 0으로 끝납니다. argv가 없으면 사용자의 로그인 셸입니다. 인터프리터는 커널을 띄울 때와 같게 고릅니다.
- **찾기.** 키퍼는 커널과 같은 발견 그룹에 `term` announce를 보내고 끝날 때 `term_bye`를 보냅니다(PROTOCOL §7.1). `darkpyonix term list [--project P] [--json]`은 query 뒤 받은 announce로 목록을 만듭니다. 터미널을 적은 파일은 없습니다.
- **붙기.** 키퍼의 소켓(POSIX 유닉스 도메인 소켓 0600, 폴더 0700; Windows 사용자 전용 DACL의 이름 있는 파이프)에 여러 클라이언트가 동시에 붙습니다. 프레임은 PROTOCOL §7.2입니다. 붙을 때 고리 버퍼(기본 4 MiB)의 내용이 오프셋과 함께 오고, 그 뒤 출력이 이어집니다. `from_offset`을 주면 그 뒤만 받습니다(고리에서 빠진 부분은 `SNAPSHOT`으로 대신). 고리의 내용과 다시 보내는 출력은 1 MiB 프레임 한도 안에서 `SNAPSHOT` 하나와 이어지는 `OUTPUT` 프레임들로 나뉘어 옵니다(PROTOCOL §7.2). `darkpyonix term attach ID`는 지금 터미널에서 붙습니다. Ctrl-]로 떠나면 종료 코드 0이고, 붙어 있는 동안 자식이 끝나면 자식의 종료 코드로 끝납니다(신호로 끝났으면 128+신호).
- **프레임 중계.** `darkpyonix term attach --frames ID`는 화면을 다루지 않고 키퍼 소켓의 바이트를 그대로 중계합니다. 표준 입력은 키퍼로, 키퍼가 보낸 것은 표준 출력으로 갑니다. 그래서 첫 프레임 `HELLO`부터 모든 프레임(PROTOCOL §7.2)은 부르는 쪽이 씁니다. 중계하기 전에 상대가 같은 계정인지 확인합니다(PROTOCOL §3.2). POSIX에서는 소켓과 그 폴더가 자기 uid 소유이고 폴더에 그룹·다른 사용자 쓰기 권한이 없어야 합니다. Windows에서는 파이프 서버 프로세스의 SID가 자기 SID와 같아야 합니다. 확인에 실패하거나 ID가 없으면 아무것도 중계하지 않고 표준 오류에 이유를 쓴 뒤 종료 코드 1로 끝납니다. 키퍼가 연결을 닫거나 표준 입력이 끝나면 연결을 닫고 종료 코드 0으로 끝납니다. 터미널은 그대로 남습니다. 파이프 서버의 계정을 직접 읽을 수 없는 클라이언트를 위한 것입니다(Windows의 VS Code 확장, Ember SPEC FR-P9).
- **실행.** `darkpyonix term run [--cwd D] [--project P] [--tag k=v]... (-c 명령 | [--] argv...)`는 `command` 종류의 새 터미널을 만들고 지금 터미널에서 붙어, 자식이 끝나면 그 종료 코드로 끝납니다. `-c 명령`은 사용자의 셸(`$SHELL -c`, Windows `COMSPEC /c`)로 돌립니다. VS Code의 `automationProfile`(작업, 디버그 `runInTerminal`)이 이것을 셸처럼 부릅니다. 부른 쪽이 끊겨도(창 닫힘) 터미널은 계속 돕니다.
- **끝내기.** 자식이 끝나면 키퍼는 종료 코드와 마지막 출력을 들고 살아 있으면서 `state: exited`로 알립니다. `darkpyonix term kill ID [--signal S]`는 자식의 프로세스 그룹과, 다르면 PTY의 전경 프로세스 그룹에도 신호를 보냅니다(기본 `SIGHUP`, 3초 뒤 `SIGKILL`; Windows는 ConPTY를 닫고 잡을 끝냄). `darkpyonix term rm ID`는 끝난 터미널의 키퍼를 끝냅니다(실행 중이면 `409`처럼 거절, 종료 코드 1). 끝난 키퍼는 붙은 클라이언트 없이 24시간이 지나면 스스로 끝납니다.
- **수명.** 키퍼는 매니저, 에디터 서버, 확장에 기대지 않습니다. 매니저 서비스가 멈춰도 키퍼는 살아 있습니다(FR-M7 개정).
- **`code` CLI.** 키퍼는 셸에 `VSCODE_IPC_HOOK_CLI=$DARKPYONIX_HOME/sockets/vscode-cli/<id>.sock`을 줍니다. 그 경로는 클라이언트가 `SET_CLI_HOOK`(PROTOCOL §7.2)으로 알린 지금 에디터 서버의 연결 소켓으로 키퍼가 바꿔 거는 심볼릭 링크입니다(Windows는 같은 이름의 파이프를 키퍼가 중계). 에디터 서버가 다시 떠도 셸 안의 `code <파일>`이 지금 서버로 갑니다.
- 수용 기준: (1) `term new`가 announce 한 줄을 쓰고, `term list`에 같은 ID가 보입니다. (2) 두 클라이언트가 같은 출력을 같은 오프셋으로 받고, 한쪽의 입력이 셸에 갑니다. (3) 매니저를 `SIGKILL`하고, 매니저 서비스를 멈춰도 키퍼와 셸이 살아 있고 다시 붙으면 화면이 이어집니다. (4) 자식이 끝나면 `exited`와 종료 코드가 announce에 있고, `rm` 뒤 announce가 멈춥니다. (5) 에디터 서버를 다시 띄운 뒤 영구 셸의 `code 파일`이 새 서버에서 파일을 엽니다. (6) macOS, Linux, Windows CI에서 돕니다.
- 구현(#174): POSIX 키퍼(`darkpyonix/kernel/_term_keeper.py`)와 만들기·찾기·붙기·끝내기·복원(`darkpyonix/kernel/_term.py`, `python -m darkpyonix._term new|list|kill|rm|restore`)은 됨, CI 실행 47454444225에서 Linux(3.8·3.10·3.12·3.13·3.14)와 macOS(3.13) 통과. Rust `darkpyonix term`이 그 모듈을 부르고, 전용 매니저가 시작할 때 `term restore`를 띄웁니다(매니저 비밀은 지움; `term_cli.rs`가 Linux 47454444225와 macOS 48210527991에서 통과). `term attach`(Ctrl-]로 떠남, 창 크기를 따름)도 됨. Windows 키퍼(`darkpyonix/kernel/_conpty.py`: ConPTY와 잡 객체, 사용자 전용 파이프, `code` CLI 파이프 중계)와 Windows `term attach`(콘솔 VT 모드)는 CI run 47454444225의 Python on Windows(3.8, 3.13)에서 `tests/test_fr_m11_term_keeper_windows.py` 8개 모두 통과.
- 테스트(`tests/test_fr_m11_term_keeper.py`, Rust CLI는 `darkpyonix/manager/crates/darkpyonix/tests/term_cli.rs`): `test_fr_m11_term_new_prints_the_announce_and_list_shows_it`, `test_fr_m11_two_clients_share_output_offsets_and_input`, `test_fr_m11_from_offset_resumes_after_a_detach`, `test_fr_m11_keeper_survives_the_manager_and_its_service`, `test_fr_m11_exited_terminal_keeps_code_and_output_until_rm`, `test_fr_m11_kill_ends_the_process_group`, `test_fr_m11_rm_refuses_a_running_terminal`, `test_fr_m11_term_attach_types_into_the_terminal_and_detaches_with_ctrl_bracket`, `test_fr_m11_code_cli_follows_the_current_editor_server`, `test_fr_m11_keeper_imports_the_standard_library_only`. Windows(`tests/test_fr_m11_term_keeper_windows.py`): 수용 기준 (3)은 `test_fr_m11_windows_keeper_outlives_its_callers_job`(CI 실행 48220714030 통과, 키퍼를 띄운 프로세스를 kill-on-close 잡에 넣고 잡을 닫아도 키퍼가 살아 있고 다시 붙으면 입력과 출력이 이어짐).

### FR-M12 재부팅 뒤 영구 터미널 복원 — `Draft` (INTENT D28 "herdr처럼", Ember FR-P8, #1259)
재부팅 뒤 실행 중이던 영구 터미널이 같은 ID로 다시 뜹니다. herdr의 세션 파일과 같은 범위만 저장합니다.
- **복원 상태.** 키퍼마다 `$DARKPYONIX_HOME/terms/<id>.restore.json`(0600, 폴더 0700) 하나를 키퍼만 원자적으로(임시 파일 뒤 이름 바꿈)씁니다. 내용: `{format: 1, term_id, kind, cwd, project, title, tags, size, agent?}`. `kind`는 `shell`(사용자의 로그인 셸), `agent`(에이전트 CLI), `command`(그 밖의 argv)입니다. `agent`는 `{kind, resume_id}`이고 클라이언트가 `SET_RESTORE`(PROTOCOL §7.2)로 알립니다. 환경 변수, argv, 화면, 스크롤백은 쓰지 않습니다.
- **다시 띄우기.** 매니저(FR-M7 서비스로 로그인 때 시작)는 시작할 때 announce가 없는 복원 상태마다 같은 `term_id`로 키퍼를 띄웁니다. `shell`은 그 `cwd`의 로그인 셸, `agent`는 그 에이전트를 재개 ID로 다시 띄운 명령(Claude Code `--resume <id>`, Codex `resume <id>`, Gemini `--resume <id>`)이고, `command` 터미널은 복원 상태를 쓰지 않으므로 다시 뜨지 않습니다(다시 돌리면 부작용이 반복될 수 있음). 새 키퍼는 첫 출력 앞에 흐린 한 줄 `재시작 후 복원됨`을 쓰고 announce에 `restored_at`을 답니다. `KILL`이나 `rm`으로 끝나면 복원 상태를 바로 지웁니다. 밖에서 온 신호로 끝난 자식(기계가 꺼질 때)은 복원 상태를 남깁니다. 자식이 스스로 끝난 때는 아래의 유예를 둡니다.
- **스스로 끝난 자식의 유예.** *[leader 승인] (darkpyonix leader, 2026-12-28, #184)* 자식이 종료 코드로 끝나면 키퍼는 복원 상태를 10초 뒤에 지웁니다. 그 전에 키퍼가 SIGTERM을 받거나 죽으면 남깁니다. 까닭: 기계가 꺼질 때는 자식과 키퍼에 SIGTERM이 함께 오고, SIGTERM을 받아 종료 코드(0, 143)로 끝나는 에이전트 CLI나 SIGHUP에 코드로 끝나는 zsh는 사용자가 `exit`한 것과 구별되지 않습니다. 구별되는 것은 키퍼가 그 뒤에도 살아 있는지뿐입니다. systemd와 launchd는 두 신호를 거의 동시에 보내므로 10초면 넉넉합니다. 대가: `exit`하고 10초 안에 기계를 끄면 그 터미널이 한 번 더 뜹니다. 잃는 쪽보다 낫습니다. 유예 중에 `rm`하거나 키퍼가 쉬는 시간이 다 되어 스스로 끝나면 바로 지웁니다. 끝난 터미널은 크기를 바꾸거나 `SET_RESTORE`를 받아도 복원 상태를 다시 쓰지 않습니다.
- **목록에 쓰지 않음.** 목록과 발견은 FR-M11의 announce뿐입니다. 복원 상태는 매니저가 시작할 때만 읽습니다.
- **키퍼 하나만.** 같은 `term_id`의 키퍼가 이미 살아 있으면 새 키퍼는 announce도 자식도 없이 바로 끝납니다. 키퍼가 스스로 지킵니다(POSIX는 소켓 옆 잠금 파일의 `flock`, Windows는 첫 파이프 인스턴스). 커널의 파일당 하나와 같은 방식이라, 복원을 두 번 하거나 매니저 둘이 동시에 복원해도 터미널은 하나입니다.
- **망가진 복원 파일.** JSON이 아니거나, `format`이 1이 아니거나, 파일 이름이 `term_id`와 맞지 않거나, `kind`를 모르면 지우지 않고 건너뛰며 표준 오류에 한 줄 씁니다. 데이터를 잃지 않습니다.
- **에이전트 CLI가 없으면.** 재개할 에이전트 명령이 `PATH`에 없으면 그 `cwd`의 로그인 셸로 띄우고 첫 줄에 이유를 씁니다. 복원 파일의 `agent`는 그대로 두어 CLI가 다시 설치되면 다음 복원에서 재개합니다.
- 수용 기준: 모든 키퍼와 매니저를 `SIGKILL`하고 전용 매니저(`darkpyonix manager --dedicated`, FR-M7 서비스가 띄우는 것)를 다시 띄우면 같은 `term_id`의 셸이 같은 `cwd`에서 `restored_at`과 함께 보이고, 에이전트 터미널은 그 재개 ID로 다시 뜨며, `command` 터미널은 다시 뜨지 않습니다. 복원 파일에 환경 변수가 없고, 복원된 셸에는 `DARKPYONIX_MANAGER_TOKEN`이 없습니다. 임시(전용이 아닌) 매니저는 복원하지 않습니다. 자식과 키퍼가 SIGTERM을 함께(어느 쪽이 먼저든) 받으면, SIGTERM에 0이나 143으로 끝난 에이전트와 SIGHUP도 받은 zsh가 다시 뜹니다. 사용자가 `exit`한 셸은 유예 뒤에 다시 뜨지 않습니다. macOS와 Linux 실제 재부팅은 손으로 확인해 적습니다.
- 테스트(`tests/test_fr_m11_term_keeper.py`, POSIX 전용, macOS 로컬과 CI 통과; Windows는 `tests/test_fr_m11_term_keeper_windows.py`의 `test_fr_m12_windows_shell_comes_back_after_a_reboot`, `test_fr_m12_windows_a_shell_that_ends_with_a_code_at_a_shutdown_comes_back`, `test_fr_m12_windows_a_shell_the_user_exits_is_not_restored`): `test_fr_m12_a_shell_the_user_exits_is_not_restored`, `test_fr_m12_shell_terminals_come_back_with_their_id_and_cwd`, `test_fr_m12_agent_terminal_is_relaunched_with_its_resume_id`, `test_fr_m12_command_terminals_are_not_rerun`, `test_fr_m12_restore_file_holds_no_environment`, `test_fr_m12_codex_and_gemini_terminals_resume_with_their_ids`, `test_fr_m12_restore_twice_starts_one_keeper_per_term`, `test_fr_m12_two_restores_at_once_start_one_keeper`, `test_fr_m12_broken_restore_file_is_skipped_and_kept`, `test_fr_m12_missing_agent_cli_falls_back_to_a_login_shell`, `test_fr_m12_restored_terminal_drops_its_state_when_the_user_exits`, `test_fr_m12_term_restore_cli_prints_the_restored_announces`, `test_fr_m12_the_grace_time_is_ten_seconds`, `test_fr_m12_rm_and_an_idle_end_drop_the_state_within_the_grace_time`, `test_fr_m12_kill_drops_the_state_at_once`, `test_fr_m12_an_agent_that_ends_itself_at_a_shutdown_comes_back`, `test_fr_m12_a_shell_ended_by_sighup_at_a_shutdown_comes_back`. Rust(`darkpyonix/manager/crates/darkpyonix/tests/term_cli.rs`, Unix 전용, CI에서 Linux와 macOS 통과): `test_fr_m12_dedicated_manager_restores_terminals_at_start`, `test_fr_m12_restored_shell_has_no_manager_token`, `test_fr_m12_ephemeral_manager_does_not_restore`. CI 실행: 47454444225(#187 헤드 `a29115c`)에서 Python(Linux 3.8·3.10·3.12·3.13·3.14, macOS 3.13, Windows 3.8·3.13)과 Rust 매니저(Linux) 통과, CI 실행 48210527991(#192)에서 Rust 터미널 테스트(macOS) 통과. Linux 실제 재부팅(2026-12-28, Debian 13 aarch64 VM, `systemctl reboot` 네 번, #184): bash, zsh, SIGTERM에 143으로 끝나는 대역 에이전트가 매번 같은 ID와 `cwd`로 돌아왔고 `command` 터미널은 돌아오지 않았습니다. `exit`하고 10초 넘게 지난 셸은 돌아오지 않았고, 몇 초 만에 끈 셸은 위에 적은 대로 한 번 더 떴습니다. 유예가 없던 앞 판에서는 zsh 터미널이 있던 재부팅 세 번 중 두 번 zsh가 사라졌습니다. 복원은 매니저 대신 systemd 사용자 서비스가 매니저와 같은 명령으로 불렀고, 실제 에이전트 CLI는 쓰지 않았습니다. 남은 것: 매니저 바이너리로 Linux 재부팅, macOS 실제 재부팅(소유자).

### FR-M13 코어는 원격 전송을 모름 — `Done` (로컬 통과 2026-12-05, INTENT D29, 사용자 결정 2026-12-05, #131)
다른 기기의 CLI·IDE·에이전트는 Ember를 거쳐서만 전용 매니저에 닿습니다. 그 기기의 ember node가 매니저 포트를 Ember의 전송 위로 냅니다(Ember의 일, Ember 저장소에서 다룸).
- **듣는 곳.** 매니저는 지금처럼 자기 루프백 주소와 포트에서 HTTP로 듣습니다(FR-M1). 원격 전송, 홀펀칭, 중계, 기기 신원을 매니저가 하지 않습니다.
- **의존 없음.** 매니저 워크스페이스(`darkpyonix/manager/`의 `Cargo.toml`과 `Cargo.lock`)에 이름이 `letify`로 시작하거나 `pkarr`인 크레이트가 없습니다. 파이썬 패키지는 표준 라이브러리만 쓰므로(NFR-K2) 따로 막힙니다.
- 수용 기준: (1) 매니저 워크스페이스의 모든 `Cargo.toml`의 의존 표와 `Cargo.lock`의 패키지 목록에 `letify*`·`pkarr`가 없습니다. (2) 매니저의 듣는 주소는 FR-M1 그대로입니다.
- 테스트(`tests/test_fr_m13_no_transport_dependency.py`, 빌드 없이 실행): `test_fr_m13_manager_workspace_has_no_letify_or_pkarr_dependency`, `test_fr_m13_the_check_sees_a_forbidden_dependency`.

## 8. CLI (C)
- 연결 하나의 첫 요청만 넘길 수 있다. 같은 연결을 재사용(keep-alive)한 두 번째 이후의 스트림 요청은 넘기지 않고 매니저가 중계하므로 매니저와 함께 끝난다. 스트림을 구독하는 클라이언트는 새 연결을 써야 한다.

### FR-C1 매니저 찾기 — `Done` (사용자 지시, 2026-10-05 구현, develop CI 실행 41936239905에서 Rust 테스트 통과 확인)
매니저의 주소와 토큰을 파일로 나누지 않습니다(INTENT D4). `darkpyonix` CLI는 `DARKPYONIX_MANAGER_URL`과 `DARKPYONIX_TOKEN`이 있으면 그 매니저를 씁니다. 에이전트가 이미 아는 토큰입니다. 없으면 자기 임시 매니저를 자식 프로세스로 띄우고, 그 매니저가 표준 출력 첫 줄에 쓴 `{url, token, pid}`를 파이프로 읽어 씁니다. 토큰을 모르는 에이전트는 이렇게 자기 매니저를 씁니다. 커널은 모든 매니저가 멀티캐스트로 찾으므로 어느 매니저로 붙어도 같은 커널입니다(FR-M5).
- `darkpyonix manager`를 직접 실행해도 같은 한 줄을 표준 출력에 씁니다. 에이전트는 그 값을 환경 변수로 두고 다음 호출에 쓸 수 있습니다. 두지 않으면 호출마다 새 임시 매니저가 뜨고, 각자 `idle_timeout` 뒤에 끝납니다.
- 수용 기준: 환경 변수 없이 `darkpyonix run a.py`가 매니저를 띄워 동작하고, `DARKPYONIX_HOME/managers/`가 생기지 않습니다. 환경 변수를 주면 새 매니저를 띄우지 않습니다.
- `DARKPYONIX_MANAGER_URL`과 `DARKPYONIX_TOKEN` 중 하나만 있으면 오류입니다. 공유(`share`)는 전용 매니저가 필요해서 새 매니저를 띄우지 않고, 두 변수가 없으면 오류로 안내합니다. 띄운 매니저의 표준 오류는 `DARKPYONIX_HOME/manager.log`에 남고, 실패 메시지가 그 끝부분을 보여 줍니다.
- `manager.log` (이슈 #88, 오너 결정 K10 2026-10-25): 권한은 0600(Unix, 기존 파일도 0600으로 좁힘, Windows는 기본값)이고, 매번 덮어쓰지 않고 이어 씁니다. 1 MiB를 넘으면 다음 실행 전에 `manager.log.1`로 옮기고(이전 `.1`은 교체) 새로 시작합니다. 임시 매니저의 표준 오류에는 토큰을 쓰지 않습니다. 토큰은 표준 출력 파이프로만 갑니다. 전용 매니저가 터미널에 보여 주는 마스터 토큰 줄은 로그로 가지 않습니다. 구현됨(PR #90, CI 통과).
- 테스트: Rust `test_fr_c1_manager_log_is_created_with_mode_0600`, `test_fr_c1_manager_log_appends_and_rotates_past_the_limit`, `test_fr_c1_ephemeral_stderr_notices_carry_no_token`(`darkpyonix/manager/crates/darkpyonix/src/discovery.rs`, `src/manager.rs`), `test_fr_c1_spawned_manager_log_has_no_token_and_is_0600`(`tests/cli.rs`)
- 테스트: Rust `test_fr_c1_cli_spawns_its_own_manager_and_reads_stdout`, `test_fr_c1_cli_uses_the_given_manager`, `test_fr_c1_spawn_failure_is_reported`(`darkpyonix/manager/crates/darkpyonix/tests/cli.rs`)

### FR-C2 명령 — `Done`

| 명령 | 동작 |
|---|---|
| `darkpyonix run FILE [--cells 1,3] [--param k=v]… [--python PATH] [--queue] [--detach]` | 실행. 기본은 출력을 따라가며 보여 주고, 종료 코드는 실행 상태(ok 0, error 1, interrupted 130)를 따릅니다. 따라가는 중의 Ctrl-C는 **실행 인터럽트**입니다 |
| `darkpyonix stop FILE` | 인터럽트 |
| `darkpyonix status [FILE]`, `darkpyonix ps` | 커널 상태 / 목록 |
| `darkpyonix logs FILE [--run latest\|ID] [--follow]` | 실행 기록 출력 |
| `darkpyonix attach FILE` | 이벤트 따라가기 |
| `darkpyonix vars FILE` | 네임스페이스 |
| `darkpyonix restart FILE [--hard]`, `darkpyonix shutdown FILE [--force]` | 재시작 / 종료. `--force`만 프로세스를 죽입니다 |
| `darkpyonix kernel FILE [--python PATH]` | 실행 없이 커널만 띄움 |
| `darkpyonix share FILE --capabilities read,history[,execute,edit,manage]` | 공유 토큰 발급(전용 매니저). 능력 이름은 FR-A3 |
| `darkpyonix manager [--ephemeral\|--dedicated] [--host H] [--port P] [--idle-timeout S]` | 매니저 실행. 기본은 `--ephemeral`(FR-M3: 루프백, 유휴 시 종료, 주소와 토큰은 표준 출력으로), `--dedicated`는 FR-M4. 둘을 함께 주면 오류입니다 |
| `darkpyonix term new [--cwd D] [--size RxC] [--project P] [--tag k=v]... [--env K=V]... [-- argv]`, `term list [--project P] [--json]`, `term attach [--frames] ID`, `term run [-c CMD \| -- argv]`, `term kill ID [--signal S]`, `term rm ID`, `term restore` | 영구 터미널(FR-M11, FR-M12). 앞단은 패키지의 `darkpyonix._term`이고 이 명령은 그것을 그대로 부릅니다 |
| `darkpyonix service install --dedicated [--host H] [--port P]`, `service uninstall`, `service status` | 전용 매니저를 사용자 서비스로 등록·제거·조회(FR-M7) |
| `darkpyonix editor install --runtime ose --release T \| --runtime vsc --accept-server-license-terms [--code P] \| --runtime script --script F`, `editor use ose\|vsc\|script`, `editor autostart on\|off`, `editor status` | 에디터 서버 설치와 설정(FR-M8, 구현 대기 #162) |

- 수용 기준: `darkpyonix run a.py`를 두 번째로 실행하면 종료 코드 75와 함께 현재 실행 정보와 `--queue`/`stop` 안내를 출력합니다.
- 테스트: Rust `test_fr_c2_cli_commands`, `test_fr_c2_second_run_exits_75_with_hint`, `test_fr_c2_run_follows_outputs_and_exits_0`, `test_fr_c2_run_error_exits_1_with_traceback`, `test_fr_c2_ctrl_c_interrupts_the_run_and_exits_130`, `test_fr_c2_second_ctrl_c_detaches_and_the_run_continues`, `test_fr_c2_detach_prints_the_run_id_and_does_not_follow`, `test_fr_c2_run_options_reach_the_api`, `test_fr_c2_logs_follow_replays_the_executing_run`, `test_fr_c2_attach_follows_every_run_until_ctrl_c_detaches`, `test_fr_c2_share_on_a_dedicated_manager_prints_the_link_and_the_token_once`(`darkpyonix/manager/crates/darkpyonix/tests/cli.rs`), `test_fr_c2_every_command_parses`, `test_fr_c2_invalid_usage_is_rejected`(`darkpyonix/manager/crates/darkpyonix/src/args.rs`)
- 상태 메모 (2026-10-03 감사, 2026-11-25 갱신): `attach`(모든 실행의 출력을 따라가고, 실행이 끝나도 남으며, Ctrl-C는 인터럽트 없이 종료 코드 0으로 떨어짐)와 전용 매니저에서의 `share`(능력과 라벨을 보내고, 링크와 한 번만 보이는 토큰을 출력)는 가짜 매니저를 상대로 한 동작 시험이 있습니다(#152). `manager` 하위 명령의 동작은 FR-M3·FR-M4의 시험이 봅니다.

### FR-C3 PyPI 배포 — `Done` (INTENT D22, 이슈 #97, dry run 42039953595와 develop `b68d6ab`의 dry run 43278088730(2026-11-13)에서 5개 플랫폼 wheel과 any-wheel의 깨끗한 venv 설치·실행 통과, 릴리스 v0.3.0(`27ae87e`, 2026-11-05)의 게시 실행 42092276228이 5개 플랫폼 wheel, any-wheel, sdist를 PyPI에 올림)
PyPI의 `darkpyonix`는 플랫폼마다 `darkpyonix` 명령(Rust 바이너리, 매니저 포함)이 들어 있는 휠로 나갑니다.
- **플랫폼 휠.** `py3-none-<플랫폼>`: macOS arm64(`macosx_11_0_arm64`), macOS x86_64(`macosx_10_12_x86_64`, arm64 러너에서 `x86_64-apple-darwin` 교차 컴파일하고 같은 러너에서 Rosetta로 시험), Linux x86_64·aarch64(`manylinux_2_28`), Windows x64(`win_amd64`). 바이너리는 휠의 스크립트로 들어가 설치하면 PATH에 `darkpyonix`가 놓입니다. 커널과 런타임 API(`darkpyonix/kernel/`)도 같은 휠에 들어 있습니다.
- **지원하지 않는 플랫폼.** musl Linux(Alpine 등)는 0.3.0에서 만들지 않으며 지원하지 않습니다(README에도 적음). 그 밖에 플랫폼 휠이 없는 곳(32비트, Windows arm64 등)을 위해 `py3-none-any` 휠과 sdist를 함께 냅니다. 이 둘은 커널과 런타임 API만 담고 매니저는 없습니다. 이 휠이 깔린 곳에서 `darkpyonix` 명령은 "이 플랫폼에서는 매니저를 지원하지 않는다"고 표준 오류에 쓰고 종료 코드 1로 끝납니다. 설치는 실패하지 않습니다.
- **버전.** 단일 출처는 `darkpyonix/kernel/__init__.py`입니다. Cargo 작업 공간 버전과 `darkpyonix --version`이 같은 값이어야 하며(`packaging/check_versions.py`, `test.yml`과 릴리스 워크플로가 확인), 릴리스 태그는 `v` + 버전이어야 합니다.
- **수용 기준** (플랫폼마다, 새 가상환경에 휠만 설치한 상태에서. 소스 트리가 아닌 곳에서 실행):
  1. `darkpyonix --version`이 패키지 버전과 같은 값을 냅니다.
  2. `darkpyonix manager --ephemeral`이 표준 출력 첫 줄에 `{url, token, pid}`를 쓰고, 그 토큰으로 `GET /api/kernels`가 200을 답합니다(FR-C1, FR-M3).
  3. 작은 `.py` 파일에 대해 `darkpyonix run`이 종료 코드 0과 기대한 출력으로 끝나고, `darkpyonix ps`가 그 커널을 보여 주며, `darkpyonix shutdown`으로 끝납니다(FR-K1, 설치 없는 커널).
  4. 같은 가상환경에서 `import darkpyonix`와 `python -m darkpyonix --help`가 동작합니다.
  5. `py3-none-any` 휠을 설치한 환경에서 `darkpyonix`가 위 안내와 종료 코드 1로 끝나고 `import darkpyonix`는 동작합니다.
  6. 릴리스 워크플로는 태그가 `v` + 버전과 다르거나 바이너리 `--version`이 패키지 버전과 다르면 올리지 않고, 업로드는 GitHub Release `published`일 때 신뢰 게시(OIDC)로만 합니다. 수동 실행(`workflow_dispatch`)과, 패키징 관련 경로를 바꾼 풀 리퀘스트(`pull_request`, `paths` 필터)는 빌드와 스모크 시험까지만 하고 올리지 않습니다.
- 테스트: 위 1~5는 `publish-pypi.yml`의 플랫폼별 스모크 단계(`packaging/smoke.py`)가 증명합니다. 휠 구성(태그, 스크립트 포함, 대체 휠)은 `tests/test_fr_c3_packaging.py`가 가짜 바이너리로 확인합니다. 각 플랫폼에서 통과한 실행 기록을 여기에 붙인 뒤 `Done`으로 바꿉니다.

### FR-C4 노드가 PyPI에서 매니저를 설치 — `Agreed` (INTENT D26, 오너 결정 2026-11-25, 구현은 Ember 쪽, core는 휠(FR-C3)과 `--version`만)
ember-node는 매니저를 PyPI의 플랫폼 휠(FR-C3)로 설치합니다. 단독 바이너리 아카이브는 내지 않습니다.
- 순서: `uv`가 PATH에 있으면 `uv tool install --force darkpyonix==<버전>`(실행 파일은 `uv tool dir --bin` 아래). 없으면 `python3 -m venv $DARKPYONIX_HOME/venv`, 그 venv의 `python -m pip install darkpyonix==<버전>`(실행 파일은 `$DARKPYONIX_HOME/venv/bin/darkpyonix`, Windows는 `Scripts\darkpyonix.exe`). 시스템 파이썬에 직접 설치하지 않습니다.
- 설치 뒤 `darkpyonix --version`이 `<버전>`과 같아야 합니다. `py3-none-any` 휠만 있는 플랫폼에서는 `darkpyonix`가 종료 코드 1로 "매니저를 지원하지 않는다"고 답하므로(FR-C3), 노드는 그것을 이유로 보여 줍니다.
- core가 지킬 것: 휠의 `darkpyonix --version`이 패키지 버전과 같음(FR-C3 수용 기준 1)과 `service install`(FR-M7).

## 9. 인증과 공유 (A)

### FR-A1 커널 인증 — `Done` (사용자 결정 2026-10-04, POSIX 구현됨 #55, Windows 이름 있는 파이프 #80, Windows CI 실행 42115113942·42320659374 통과)
INTENT D5, PROTOCOL §3.2. 사용자 결정(2026-10-04): "같은 컴퓨터의 같은 계정만 통과시켜야 해." 방법은 사용자가 고른 "OS가 알려 주는 상대 계정 확인"입니다. 커널의 제어 채널은 POSIX 유닉스 도메인 소켓과 Windows 이름 있는 파이프이고, 커널은 연결마다 상대 UID(POSIX)나 SID(Windows)가 자기 계정과 같은지 OS에 묻습니다. 매니저도 커널 쪽 계정을 같은 방법으로 확인합니다. 키 파일과 HMAC은 없습니다. 클라이언트의 인증과 권한 검사는 매니저가 하고, 커널은 매니저를 믿습니다.
- 수용 기준(사용 가능한 모든 인터프리터, POSIX와 Windows):
  - 다른 OS 계정의 프로세스가 커널의 소켓이나 파이프에 붙으면 커널은 프레임을 하나도 보내지 않고 닫습니다.
  - 같은 계정의 프로세스는 키 없이 `welcome`까지 갑니다.
  - 커널은 TCP 포트를 열지 않습니다.
  - 매니저는 소켓이나 파이프 건너편이 다른 계정이면 요청을 보내지 않고 그 커널을 `kernel_unreachable`로 둡니다.
  - 런타임 홈에 `user.key`가 생기지 않습니다.
  - 다른 계정 시험은 두 번째 OS 계정을 만들 수 있는 CI에서 돕니다.
- 상태 (#55, #80): 유닉스 도메인 소켓, 상대 UID 확인(Linux `SO_PEERCRED`, macOS `LOCAL_PEERCRED`, 그 밖의 BSD `getpeereid`), `user.key`와 HMAC 삭제, `user_tag`를 OS 계정에서 만들기, Windows 이름 있는 파이프와 SID 확인까지 구현되었고, POSIX와 Windows CI 잡(`python-windows`, `rust-windows`)이 모두 통과했습니다(CI 실행 42115113942·42320659374). 파이프 DACL은 자기 SID 하나만 허용하고 `PIPE_REJECT_REMOTE_CLIENTS`를 겁니다. 실제로 다른 OS 계정을 쓰는 시험(`..._real_uid`)은 root로 도는 CI에서만 돕니다. 이 저장소의 로컬 실행에서는 건너뜁니다.
- 테스트: Python `test_fr_a1_other_account_is_refused_by_peer_identity`, `test_fr_a1_other_account_is_refused_by_peer_identity_real_uid`(root 필요), `test_fr_a1_same_account_connects_without_a_key`, `test_fr_a1_no_tcp_port_is_opened`, `test_fr_a1_manager_refuses_a_kernel_of_another_account`, `test_fr_a1_client_refuses_a_socket_of_another_kernel`, `test_fr_a1_user_tag_comes_from_the_os_account`, `test_fr_a1_long_home_falls_back_to_a_short_private_socket_dir`; Rust `test_fr_a1_manager_refuses_a_kernel_of_another_account`, `test_fr_a1_same_account_socket_passes_the_peer_check`(`dkp.rs`), `pr_2_socket_of_another_kernel_id_is_refused`. Windows(#80): Python `test_fr_a1_windows_pipe_name_uses_user_tag_and_kernel_id`, `test_fr_a1_windows_pipe_dacl_allows_only_own_sid`, `test_fr_a1_pipe_socket_adapts_a_stream_to_the_socket_calls`, `test_fr_a1_refused_pipe_peer_gets_no_byte`, `test_fr_a1_failing_account_check_counts_as_a_refusal`, `test_fr_a1_accepted_pipe_peer_is_bridged_both_ways`, `test_fr_a1_client_refuses_a_pipe_name_off_windows`(비 Windows), `test_fr_a1_failed_overlapped_allocation_releases_pipe`(플랫폼 무관), `test_fr_a1_windows_pipe_same_account_reaches_welcome`, `test_fr_a1_windows_pipe_serves_many_connections_in_turn`, `test_fr_a1_windows_pipe_peers_report_our_own_sid`, `test_fr_a1_windows_second_kernel_cannot_take_the_pipe_name`(Windows 전용); Rust `test_fr_a1_windows_pipe_server_sid_must_equal_ours`(플랫폼 무관 비교 함수), `test_fr_a1_windows_pipe_same_account_passes_the_server_check`, `test_fr_a1_windows_account_is_a_sid_string`(`home.rs`)(Windows 전용). 지웠습니다(#55): `test_fr_a1_wrong_key_is_rejected`, `test_fr_a1_hello_carries_identity_and_nonce`, `test_fr_a1_user_key_is_created_once_with_0600`, `test_fr_a1_mac_verification`.

### FR-A2 매니저 토큰 — `Done` (인증 예외와 WebSocket 토큰이 더해짐, 구현됨 #48, #49, develop CI 실행 42320659374 통과)
모든 HTTP 요청은 `Authorization: Bearer <token>`이 필요합니다. 헤더를 붙일 수 없는 SSE(`EventSource`), 2025 WebSocket 동기화(`/api/ws/kernels/{kernel_id}?token=`, FR-S9)와 공유 링크만 `?token=`을 받습니다. `/health`와 2025 인증 계열의 넷만 `Authorization: Bearer` 없이 열립니다. 초기 토큰 발급(FR-A6)은 인증이 없고, 매니저 로그인 `GET /api/auth`와 마스터 토큰 재설정 `PUT /api/auth/tokens/master`(FR-A4)는 `Authorization: Basic`의 비밀번호로, 커널 로그인 `POST /api/kernels/{kernel_id}/tokens/auth`(FR-A6)는 본문의 비밀번호로 인증합니다.
- 테스트: `test_fr_a2_requests_without_token_are_401`(Rust `darkpyonix/manager/crates/dpx-server/tests/api.rs`), Rust `test_fr_a2_cli_uses_the_token_from_stdout`(`darkpyonix/manager/crates/darkpyonix/tests/cli.rs`)

### FR-A3 권한: 능력의 집합 — `Done` (사용자 결정 2026-10-04, 구현됨 #49, develop CI 실행 42320659374 통과)
INTENT D18. 사용자 결정(2026-10-04): "권한 이름 저따위 아니거든? 시멘틱하게 다시 추론해 … 실행 권한이랑 코드 수정 권한은 다른거야. 권한 등급 개념 아니니까 이상한 방향으로 가지 마." 승인한 능력은 다섯이고 등급이 아닙니다. 토큰은 능력의 집합을 가지고, 매니저는 작업마다 그 작업의 능력 하나가 집합에 있는지만 봅니다. 능력 사이에 순서나 포함 관계는 없습니다.

| 능력 | 뜻 | 이 능력이 필요한 작업 |
|---|---|---|
| `read` | 코드 보기 | 커널 목록·상태 조회, 문서(셀 코드) 조회, 이벤트 스트림과 WebSocket 연결, `request_code`, `request_locks`, 접속자 표시와 포커스(`PUT`/`DELETE …/presence`, `cell_focus`, `cell_blur`) |
| `history` | 실행 기록과 출력 | 실행 기록 목록·내용, 문서와 스트림의 출력, `request_history`, 네임스페이스 조회, 실행 대기 결과 |
| `execute` | 실행과 인터럽트 | 실행, 인터럽트, 대기 실행 취소, 커널 시작·재시작·종료·강제 종료 |
| `edit` | 코드 수정, 셀 잠금 | 셀 생성·수정·삭제·이동, 잠금·잠금 갱신·해제(최종 소스 포함), `start_typing` |
| `manage` | 공유 설정 | 공유 목록·발급·철회(`/shares`, `tokens/share`) |

- 다섯을 모두 가진 토큰: 매니저 마스터 토큰(FR-A4), 커널 초기 토큰과 로그인 토큰(FR-A6). 공유 토큰은 발급할 때 고른 집합만 가집니다(비어 있으면 `400`). 매니저 인증 계열(`/api/auth…`)은 능력이 아니라 마스터 토큰이나 비밀번호로 엽니다(FR-A4).
- 2025 `user_permission`: 실행의 `"write"`는 `execute`, 셀 잠금·해제·편집의 `"write"`는 `edit`, 공유 설정의 `"admin"`은 `manage`입니다. 요청은 `user_permission`에 그 작업의 능력 이름을 실을 수 있습니다. 다른 이름이면 `400`이고, 허락은 토큰의 집합이 정합니다. 능력이 없으면 `403 forbidden`(2025 `INSUFFICIENT_PERMISSION`)입니다.
- 등급 이름 `viewer1`·`viewer2`·`viewer3`·`admin`·`editor`와 2025 `"write"`는 능력 이름이 아니라서 `400`입니다(INTENT D18).
- 커널 하나에 묶인 토큰(FR-A6)은 다른 커널을 가리키면 `403`이 아니라 `404`입니다. 공유 토큰 발급은 전용 매니저만 합니다. 권한 검사는 매니저만 합니다(INTENT D5).
- 커널 시작·재시작·종료를 `execute`에, 네임스페이스 조회를 `history`에 둔 것은 임시이고 사용자 재검토 예정입니다(2026-10-04, "일단 그렇게 해둬 나중에 내가 다시 볼게", PROJECT Q17).
- 수용 기준: 작업마다 그 능력이 있는 토큰은 통과하고, 없는 토큰은 `403`입니다. `["read", "edit"]` 토큰은 잠그고 고칠 수 있지만 실행은 `403`입니다. `["read", "execute"]` 토큰은 실행할 수 있지만 잠금과 수정은 `403`입니다. `["manage"]` 토큰은 공유를 만들 수 있지만 문서 조회는 `403`입니다. `["read"]` 토큰의 이벤트 스트림에는 `output`이 없습니다. `viewer2`나 `editor`로 공유를 만들면 `400`입니다. 실행 요청에 `user_permission: "edit"`을 실으면 `400`입니다.
- 철회 감지(리더 결정 2026-11-06, 추가): `read` 능력이 없는 공유는 실시간 폐기 감지를 하지 않는다. 폐기는 그 토큰의 다음 REST 호출이 받는 `401 token_revoked`로 알려진다. 근거: 출력을 받지 않는 공유라 실시간 감지의 이득이 작고, 이를 위한 폴링은 서버 부하를 만든다. 기존 수용 기준은 바꾸지 않는다.
- 테스트(Rust, `darkpyonix/manager/crates/dpx-server/tests/api.rs`·`collab.rs`·`sse.rs`): `test_fr_a3_each_operation_needs_its_capability`, `test_fr_a3_interrupt_with_a_wrong_user_permission_is_bad_request`, `test_fr_s8_execute_does_not_grant_edit`, `test_fr_a3_capabilities_have_no_order`, `test_fr_a3_tier_names_are_refused`, `test_fr_a3_user_permission_names_the_needed_capability`, `test_fr_a3_read_only_events_omit_outputs`, `test_fr_a3_token_share_is_issued_by_the_kernel`, `test_fr_a3_ephemeral_manager_refuses_token_share`, `test_fr_a3_share_tokens_are_scoped_to_one_kernel_and_capabilities`, `test_fr_a3_ephemeral_manager_refuses_share_creation`, 실제 커널과 매니저로 세 능력 집합의 보기를 시험하는 `test_fr_a3_share_views_on_a_real_kernel`(`darkpyonix/manager/crates/darkpyonix/tests/share_views.rs`). 옛 `test_fr_a3_permission_matrix`는 능력 표로 바꿨습니다(#49).
- 상태 메모(#49): 매니저는 `tier_for` 다리를 지우고 작업마다 능력 하나를 검사합니다(`darkpyonix/manager/crates/dpx-server/src/auth.rs`, `api.rs`). `POST /api/kernels/{kernel_id}/tokens/share`는 커널의 `tokens.issue`로 공유 토큰을 발급합니다. 커널 접근 토큰에 묶인 `POST /api/kernels`와 `GET /api/documents`는 다른 커널에 닿으므로 `403`입니다. 오너 결정(2026-10-25, "K1/K2 -- 우리 웹 소켓으로 하나?, K5 -- 실제 구현까지 보류 | 외 전부 추천대로"): 이 `403`을 유지합니다(K4). `404`는 특정 커널을 지목했을 때 존재를 숨기려는 규칙이고, 커널을 지목하지 않는 이 두 경로에는 해당하지 않습니다. 커널 쪽 `forbidden`은 지웠습니다. Rust는 이 환경에서 컴파일하지 않았고 CI가 검증합니다.

### FR-A4 매니저 비밀번호와 마스터 토큰 (2025 복구) — `Done` (사용자 결정 2026-10-03·2026-10-04, 구현됨 #48, 로컬 `cargo test -p dpx-server --test auth` 10건 통과 2026-11-05, develop CI 실행 42320659374 통과)
INTENT D17. 사용자 결정(2026-10-03): "원 설계대로 복구". 범위는 사용자 확인(2026-10-04): "매니저 단위 맞아." 전용 매니저는 비밀번호 하나와 마스터 토큰 하나를 둡니다. 2025 API 명세서 요약표의 네 기능이고, 경로는 버전 없이 `/api` 아래입니다(INTENT D16). 임시 매니저는 이 넷에 `403 forbidden`으로 답합니다. 임시 매니저에는 비밀번호가 없고, 토큰은 자기를 띄운 프로세스에게 표준 출력으로만 알리기 때문입니다(FR-M3).

| 2025 기능 | 2025 경로와 설명 | 이 API | 인증 | 결과 |
|---|---|---|---|---|
| 로그인 | `GET /auth`, "비밀번호를 세션에 넣어서 진행" | `GET /api/auth` | 비밀번호(`Authorization: Basic`, 사용자 이름은 비움) | `{token}`: 이 매니저의 마스터 토큰 |
| 비밀번호 재설정 | `PUT /auth/password`, "토큰을 인증하고, 새 비밀번호 등록" | `PUT /api/auth/password` | 마스터 토큰. 비밀번호가 아직 없으면 초기 토큰(FR-A6)도 됨 | `{message}` |
| 마스터 토큰 재설정 | `PUT /auth/tokens/master`, "비밀번호를 인증하고, 새 토큰 발행" | `PUT /api/auth/tokens/master` | 비밀번호(`Authorization: Basic`) | 새 마스터 토큰. 이전 마스터 토큰은 `401` |
| 공유 토큰 재설정 | `PUT /auth/tokens/shared/{token_type}`, "마스터 토큰을 세션에 넣어 인증하고, 각 타입별 공유 토큰 생성" | `PUT /api/auth/tokens/shared/{token_type}` | 마스터 토큰 | 그 타입의 매니저 공유 토큰을 새로 만들고, 이전 것은 거둠. `token_type`은 능력 집합을 `+`로 이은 것(`read+history`, 순서는 `read`·`history`·`execute`·`edit`·`manage`) |

- 이 마스터 토큰이 전용 매니저의 마스터 토큰(FR-M4)입니다. 하나뿐이고 이 매니저의 모든 커널에 통합니다.
- 매니저 공유 토큰은 이 매니저로 들어오는 모든 커널에 그 타입의 능력 집합(FR-A3)으로 통합니다. 이 매니저에만 있으므로 다른 매니저에서는 통하지 않습니다. 커널 하나에 묶여 어느 매니저로든 통하는 토큰은 커널 접근 토큰입니다(FR-A6).
- 비밀번호는 솔트를 넣은 느린 해시로, 토큰은 해시로만 그 매니저의 `manager.db`에 둡니다. 커널은 비밀번호와 토큰을 모릅니다(INTENT D5).
- 2026-10-03 초안의 "파일마다 비밀번호"와 파일 단위 경로(`/api/kernels/{kernel_id}/password`, `/tokens/master`, `/tokens/shared/{token_type}`)는 지웠습니다. 2025 상세 페이지의 `PASSWORD_NOT_SET: Password has not been set for this kernel`은 이제 "이 매니저에 비밀번호가 없음"으로 읽습니다.
- 사용자 결정(2026-10-04, "이대로", PROJECT Q15): "세션에 넣어서"를 `Authorization: Basic`으로 읽은 것, 2025 `token_type`(`viewer1`…)을 능력 집합 표기로 읽은 것, 그리고 비밀번호가 이미 있는 매니저에서는 초기 토큰으로 비밀번호를 바꿀 수 없게 한 것(`403`). 뒤의 것이 없으면 인증 없이 받는 초기 토큰(FR-A6)으로 누구나 매니저 비밀번호를 바꿀 수 있습니다.
- 오류 코드: 2025 `PASSWORD_NOT_SET` → `400 password_not_set`, `INVALID_TOKEN` → `401 unauthorized`, `TOKEN_BLACKLISTED` → `401 token_revoked`, `INSUFFICIENT_PERMISSION` → `403 forbidden`, `KERNEL_NOT_FOUND` → `404 not_found`.
- 수용 기준: 비밀번호가 없는 전용 매니저에서 초기 토큰으로 비밀번호를 정하고, `GET /api/auth`로 마스터 토큰을 받습니다. `PUT /api/auth/tokens/master` 뒤 이전 마스터 토큰은 `401`입니다. 비밀번호가 있는 매니저에서 초기 토큰으로 `PUT /api/auth/password`는 `403`입니다. 비밀번호 전 로그인은 `400 password_not_set`입니다. 비밀번호는 매니저마다 하나라서, 같은 비밀번호로 그 매니저의 어느 커널에도 로그인합니다(FR-A6). 공유 토큰 재설정 뒤 그 타입의 이전 토큰은 `401 token_revoked`이고, 그 토큰으로 연 스트림은 닫힙니다(FR-M6). 임시 매니저는 넷 모두 `403`입니다.
- 시도 제한 (#87, 사용자 결정 K9 2026-10-25 "지금은 제한 없음, 이슈로 추적"의 후속, CI 실행 45060928376의 Rust 매니저 잡에서 세 시험 통과): 비밀번호를 받는 세 곳(`GET /api/auth`, `PUT /api/auth/tokens/master`, `POST /api/kernels/{kernel_id}/tokens/auth`)이 같은 제한을 공유합니다. 비밀번호가 매니저마다 하나이므로(위) 카운터도 매니저마다 하나이고, 출발지 주소로 나누지 않습니다(허브 중계 뒤에서는 모든 요청이 같은 주소로 보여 믿을 수 없습니다). 비밀번호 시도가 연달아 3번(`password_free_attempts`) 틀리는 동안은 그대로 `401`입니다. 3번째 실패부터 잠금이 걸려, 마지막 시도 시각에서 `1초 × 2^(연속 실패 − 3)`(최대 5분) 동안 비밀번호를 검사하지 않고 `429 too_many_attempts`로 답합니다. 응답에 `Retry-After`(초)와 `data.retry_after`가 있고, 맞는 비밀번호도 잠금 중에는 같은 `429`입니다(PBKDF2도 돌리지 않습니다). 잠금이 풀린 뒤 맞는 비밀번호는 정상으로 통하고 카운터를 0으로 되돌립니다. 틀리면 더 긴 잠금이 걸립니다. 카운터는 메모리에만 있어 매니저를 다시 띄우면 0이 됩니다. 비밀번호가 없는 매니저(`400 password_not_set`)와 임시 매니저(`403`)는 세지 않습니다. 대가: 공격자가 일부러 틀려서 주인을 최대 5분 잠글 수 있습니다. 마스터 토큰을 가진 쪽은 이 경로를 쓰지 않으므로 영향이 없습니다. 수용 기준: 틀린 비밀번호를 연달아 시도하면 4번째부터 `429`와 `Retry-After`를 받고, 잠금 중에는 맞는 비밀번호도 `429`이며, 잠금이 풀린 뒤 맞는 비밀번호는 `200`이고, 그 뒤 카운터가 0으로 돌아가 틀린 비밀번호가 다시 `401`입니다. 세 경로가 카운터를 공유합니다. 설정 `password_free_attempts`(3), `password_delay_base`(1초)는 테스트가 줄여 씁니다. 테스트(`darkpyonix/manager/crates/dpx-server/tests/auth.rs`): `test_fr_a4_repeated_wrong_passwords_are_delayed_with_429`, `test_fr_a4_locked_manager_refuses_the_correct_password_until_it_expires`, `test_fr_a4_login_paths_share_one_attempt_counter`. 세 시험은 CI 실행 45060928376(develop `256c8a7`과 같은 트리)의 `Rust manager` 잡에서 통과했습니다.
- 테스트: `test_fr_a4_first_password_login_and_master_reset`, `test_fr_a4_login_before_password_is_400`, `test_fr_a4_initial_token_cannot_replace_an_existing_password`, `test_fr_a4_one_password_per_manager`, `test_fr_a4_shared_token_reset_revokes_the_previous_token`, `test_fr_a4_ephemeral_manager_refuses_auth_family`, `test_fr_a4_password_is_stored_as_a_salted_slow_hash`, `test_fr_a5_password_and_master_reset_survive_a_manager_restart`(`darkpyonix/manager/crates/dpx-server/tests/auth.rs`)
- 구현 메모(#48): 비밀번호는 PBKDF2-HMAC-SHA256(12만 회, 16바이트 소금)이고 `manager.db`의 `manager_auth`에 `pbkdf2-sha256$회수$소금$해시`로 둡니다(새 의존성 없이 `sha2`로 직접 구현). 마스터 토큰은 해시로만 두므로(`manager_auth.master_sha256`) `GET /api/auth`는 이 프로세스가 값을 아는 동안 그 값을, 재설정 뒤 매니저를 다시 띄운 경우처럼 모르면 새 마스터 토큰을 발급해 돌려줍니다. K5는 이 동작으로 확정합니다 *[leader decision, 2026-12-05]*. 재설정한 마스터 토큰은 다시 띄운 뒤에도 설정의 마스터 토큰보다 앞섭니다. 매니저 공유 토큰은 `manager_shared`에 해시로 두고, 재설정하면 이전 것에 거둔 표시를 남겨 `401 token_revoked`를 줍니다. 비밀번호 경로에는 커널 ID가 없어서, 초기 토큰은 떠 있는 커널들에 물어 찾습니다. 오너 결정(2026-10-25, "K1/K2 -- 우리 웹 소켓으로 하나?, K5 -- 실제 구현까지 보류 | 외 전부 추천대로"): 이 방식을 유지합니다(K8). 이 경로는 드물게 쓰이고 커널은 해시만 답하며, 커널 수가 문제 되면 그때 요청에 커널 ID를 받는 방식을 봅니다. 비밀번호 시도 횟수 제한은 지금 두지 않고 이슈 #87로 추적합니다(K9). 외부 노출(허브)이 구체화될 때 지수적 지연을 함께 설계합니다. 공유 토큰 재설정은 이전 토큰의 공유 ID를 모아 떠 있는 모든 커널에 `streams.close {share_id}`를 보내 그 토큰으로 연 스트림을 닫습니다(FR-M6, PROTOCOL §3.7.4, `test_fr_m6_resetting_a_shared_token_closes_streams_of_the_old_one`). 마스터 토큰으로 연 스트림은 그대로입니다.

### FR-A5 토큰 수명 (2025 복구) — `Done` (사용자 결정 2026-10-03, 구현됨 #48, develop CI 실행 42320659374 통과)
2025 설계: "커널이 파일과 논리 커널로 분리되어 커널이 지워지면 토큰은 보관되나, 파일이 지워지면 토큰도 지워져야 함", "공유 버튼을 눌렀다가 다시 해제하고 다시 누르는 경우 토큰 초기화 필요".
- 커널을 종료하거나 재시작해도, 매니저를 다시 시작해도 그 커널의 접근 토큰(초기 토큰, 로그인 토큰, 공유 토큰, FR-A6)은 남습니다.
- 토큰은 커널이 들고 있습니다. 사용자 결정(2026-10-04): "커널이 들고 있게". 커널이 토큰을 해시로 영속화하고(FR-K10), 다시 뜨면 읽어 옵니다. 매니저는 토큰 파일을 읽거나 쓰지 않고, 제어 채널로 커널에 확인을 요청합니다(PROTOCOL §6). 같은 계정의 어느 매니저든 같은 커널에 묻기 때문에, 한 매니저에서 받은 토큰이 다른 매니저로도 통합니다. 사용자(2026-10-04): "매니저가 여러개잖아."
- 커널이 떠 있지 않을 때 토큰을 확인해야 하면 매니저가 그 커널을 먼저 띄웁니다(FR-M2의 ensure). 커널이 10초 안에 뜨지 않으면 `504`입니다.
- 파일이 지워지면 그 파일의 토큰을 모두 지웁니다. 커널은 자기 파일이 지워진 것을 알아채면(FR-S5, 1초 안) 저장소를 지웁니다. 파일이 없으면 커널이 뜰 수 없으므로 그 토큰은 더 확인되지 않습니다. 저장소는 파일과 수명을 같이 하는 곳에 두고, 위치는 노트북 옆 `__runs__/<파일>/tokens.json`입니다 *[leader decision, 2026-12-05]*. 파일을 옮기거나 이름을 바꾸면 커널 ID가 바뀌므로(INTENT D1) 옛 경로의 토큰도 같은 규칙을 따릅니다. 오너 결정(2026-10-25, "K1/K2 -- 우리 웹 소켓으로 하나?, K5 -- 실제 구현까지 보류 | 외 전부 추천대로"): 토큰 저장소는 경로만 봅니다(K7, v1). inode나 내용 해시는 저장하지 않습니다. 파일이 지워지면 1초 안에 알아채므로 틈이 작고, inode 비교는 오탐 위험이 있습니다. 커널 ID에서 경로를 되짚는 일은 새 표를 두지 않고 커널이 announce의 `path`로 스스로 알립니다(K6, PROTOCOL §2.4, FR-D1).
- 공유를 거둔 뒤 다시 공유하면 새 토큰이 나옵니다. 거둔 토큰은 커널 저장소에 거둔 표시(`revoked_at`, 2025 `blacklisted`)로 남고 되살리지 않습니다.
- 매니저 비밀번호, 마스터 토큰, 매니저 공유 토큰(FR-A4)은 이 규칙 밖입니다. 그 매니저의 `manager.db`에 있고 매니저와 함께 갑니다.
- 수용 기준: 커널 종료와 매니저 재시작 뒤에도 같은 공유 토큰이 통합니다. 매니저 A에서 받은 초기 토큰, 로그인 토큰, 공유 토큰이 같은 계정의 매니저 B(임시 매니저 포함)에서도 통합니다. 커널이 꺼져 있을 때 토큰을 확인하면 매니저가 커널을 띄우고 확인합니다. 파일을 지우면 그 토큰이 통하지 않고 커널의 토큰 저장소가 남지 않습니다. 공유를 거두고 다시 만들면 토큰이 다릅니다. 매니저는 토큰 저장소를 열지 않습니다.
- 테스트(커널 쪽, `tests/test_pr_7_tokens.py`): `test_fr_a5_tokens_survive_a_new_kernel_process`(종료·재시작 뒤 생존), `test_fr_a5_file_deleted_removes_the_store`(파일을 지우면 저장소 삭제), `test_fr_a5_revoke_closes_streams_and_reissue_gives_a_new_token`(다시 공유하면 새 토큰), `test_fr_a6_expired_share_is_not_valid`(만료). 매니저 쪽: `test_fr_a5_password_and_master_reset_survive_a_manager_restart`, `test_fr_a6_initial_token_has_no_limit_and_works_through_any_manager`(`tests/auth.rs`).
- 테스트(계획, 매니저 쪽): `test_fr_a5_manager_starts_the_kernel_to_verify_a_token`(지금은 id만으로 띄울 수 없어 `404`, FR-A6 구현 메모), `test_fr_a5_manager_never_opens_the_token_store`

### FR-A6 커널 접근 토큰 (2025 복구) — `Done` (사용자 결정 2026-10-03·2026-10-04, 구현됨 #48, #120, develop CI 실행 42320659374 통과)
INTENT D17. 2025 상세 페이지의 `/kernels/{kernel_id}/tokens/…`는 그 커널에 접근하는 토큰입니다. 사용자(2026-10-04): "아니, 그게 아니고 해당 커널에 접근 가능한 토큰을 말하는거야. 매니저가 여러개잖아."

| 2025 기능 | 2025 경로 | 이 API | 인증 | 결과 |
|---|---|---|---|---|
| 초기 토큰 | `POST /kernels/{kernel_id}/tokens/initial` | `POST /api/kernels/{kernel_id}/tokens/initial` | 없음 | `{token, capabilities: [다섯 모두], password_required: true}` |
| 로그인 | `POST /kernels/{kernel_id}/tokens/auth` | `POST /api/kernels/{kernel_id}/tokens/auth` | 본문의 비밀번호(요청을 받은 매니저의 비밀번호, FR-A4) | `{token, kernel_id, capabilities}` |
| 공유 토큰 발급 | `POST /kernels/{kernel_id}/tokens/share` | `POST /api/kernels/{kernel_id}/tokens/share`. 같은 일을 `POST /api/kernels/{kernel_id}/shares`도 함(이름표와 만료를 더 받음) | 그 커널의 `manage` | `{share_id, share_token, capabilities, share_url}` |
| 토큰 확인 | `GET /kernels/{kernel_id}/tokens/{token}/verify` | `GET /api/kernels/{kernel_id}/tokens/{token}/verify` | 같은 토큰 | `{valid, kernel_id, capabilities, blacklisted, password_set}` |

- 초기 토큰은 2025 명세 그대로입니다. 커널을 열 때 자격 증명 없이 받고(본문은 2025처럼 `{kernel_id}`를 실을 수 있음), 응답은 2025 `{token, permission: "admin", password_required: true}`에서 `admin`을 다섯 능력 모두로 적은 `{token, capabilities: ["read", "history", "execute", "edit", "manage"], password_required: true}`입니다(FR-A3). 커널 ID 형식이 틀리면 `400`(2025 `INVALID_KERNEL_ID`)입니다. 발급 횟수, 출발지(루프백), 쓰임새에 제한을 두지 않습니다. 사용자 결정(2026-10-04): "초기 토큰은 애초에 열 때 토큰을 발급했을건데 뭐가 문제야? 토큰이 없으면 연결이 안되잖아. 초기 토큰 발급은 건드리지 마." 리더가 더했던 "한 번만 발급"(`409 already_initialized`)과 "비밀번호 설정에만 씀"은 지웠습니다(PROJECT Q11).
- 로그인은 비밀번호를 받아 그 커널의 접근 토큰을 줍니다. 비밀번호는 매니저마다 하나이므로(FR-A4) 요청을 받은 매니저의 비밀번호입니다.
- `password_set`은 요청을 받은 매니저에 비밀번호가 있는지입니다.
- 커널 접근 토큰은 그 커널 하나에만 묶입니다. 다른 커널을 가리키면 `403`이 아니라 `404`입니다(FR-A3).
- 커널 접근 토큰은 `dpk_`로 시작합니다(오너 결정 2026-11-23, "토큰 접두어로 구분", INTENT). 매니저는 모르는 토큰이 `dpk_`로 시작하고 URL이 지목한 커널이 모를 때만 떠 있는 다른 커널들에 `tokens.verify`로 묻습니다. 주인 커널이 있으면 다른 커널을 지목한 경로는 `404 not_found`, 커널을 지목하지 않는 경로는 `403 forbidden`(K4)입니다. 접두어가 없는 모르는 토큰, 꺼진 커널의 토큰은 `401 unauthorized`입니다.
- 어느 매니저로 들어와도 통합니다. 토큰은 커널이 들고 있고, 매니저는 발급·확인·철회를 제어 채널로 커널에 요청합니다(FR-A5, FR-K10, PROTOCOL §6). 커널이 떠 있지 않으면 매니저가 먼저 띄웁니다(FR-M2). 초기 토큰과 확인은 임시 매니저에서도 됩니다. 공유 링크는 전용 매니저 설정(`share_base`)이 필요해서 공유 토큰 발급만 전용 매니저가 합니다(FR-A3).
- 저장소 위치는 노트북 옆 `__runs__/<파일>/tokens.json`으로 확정했습니다(#48) *[leader decision, 2026-12-05]*. 원칙은 커널만 접근하고, 노트북 파일과 수명을 같이 한다는 것입니다(PROJECT Q16).
- 수용 기준: 초기 토큰을 두 번 받으면 두 토큰이 모두 통합니다. 로그인으로 받은 토큰은 그 커널에 통하고, 다른 커널에는 `404`입니다. 전용 매니저에서 받은 토큰이 같은 커널의 임시 매니저에서도 통합니다. `POST /api/kernels/{kernel_id}/tokens/share`의 응답이 2025 필드(`share_token`, `share_url`)와 `capabilities`를 담습니다. 거둔 토큰의 확인은 `401 token_revoked`입니다.
- 매니저 DB 공유(`POST /shares`)도 커널이 발급한 공유 토큰과 같은 토큰이라 `verify`가 받는다. 그 커널의 토큰이면 `200`과 공유의 능력, 다른 커널의 토큰이나 모르는 토큰, 만료된 토큰은 구별 없이 `401 unauthorized`다. 철회한 공유는 `shares`에서 지우고 토큰 해시만 별도 표 `shares_revoked`에 철회 시각과 함께 남겨 `verify`와 사용이 모두 `401 token_revoked`가 된다. 다른 커널의 경로에서는 모르는 토큰처럼 `401 unauthorized`다. 옛 바이너리는 `shares`만 읽으므로 되돌려도 철회한 토큰이 다시 살아나지 않는다. 철회 기록은 90일이 지나면 매니저가 열릴 때 지우고, 그 뒤에는 모르는 토큰처럼 `401 unauthorized`다(리더 결정 2026-11-06, 오너 변경 가능. 공유 토큰 수명보다 충분히 길고, 저장소가 무한히 커지지 않게 한다). 철회와 정리는 `BEGIN IMMEDIATE`로 한 번에 하며, 개발 빌드가 `shares.revoked_at`에 남긴 철회 행은 처음 열 때 `shares_revoked`로 옮긴다(이 열은 v0.3.0에 없었으므로 릴리스된 DB에는 없다). 토큰은 SHA-256 해시로만 저장한다.
- 테스트: `test_fr_a6_initial_token_has_no_limit_and_works_through_any_manager`, `test_fr_a6_verify_reports_validity_and_revocation`, `test_fr_a4_one_password_per_manager`(`darkpyonix/manager/crates/dpx-server/tests/auth.rs`), 커널 쪽 `test_pr_7_*`, `test_fr_a5_*`(`tests/test_pr_7_tokens.py`). 공유 토큰 발급(`POST .../tokens/share`)과 능력 집합 검사는 #49입니다.
- 테스트(매니저 DB 공유, `darkpyonix/manager/crates/dpx-server/tests/auth.rs`): `test_fr_a6_verify_accepts_manager_db_shares`, `test_fr_a6_verify_refuses_an_expired_db_share`, `test_fr_a6_db_share_store_opens_a_database_of_the_old_schema`, `test_fr_a6_a_revoked_db_share_cannot_come_back_with_an_older_binary`, `test_fr_a6_revoked_db_share_records_are_forgotten_after_ninety_days`, `test_fr_a6_a_revoked_db_share_of_another_kernel_is_unauthorized`, `test_fr_a6_db_share_store_moves_revoked_rows_of_a_development_database`, `test_fr_a6_two_stores_can_revoke_at_the_same_time`
- 구현 메모(#48, 2026-11-23 고침): 처음에는 다른 커널에 낸 커널 접근 토큰이 `401`이었습니다(어느 커널의 토큰인지 매니저가 몰랐음). 오너 결정(2026-11-23)으로 `dpk_` 접두어를 두어 위 규칙대로 `404`·`403`입니다(`test_fr_a6_kernel_token_is_404_on_another_kernel_and_403_without_one`, 커널 쪽 `test_pr_7_issued_tokens_carry_the_kernel_prefix`). 떠 있지 않은 커널은 id만으로 띄울 수 없어서 초기 토큰 발급과 확인이 `404`입니다. 능력 집합은 #49에서 작업마다 능력 하나를 검사하는 것으로 바뀌었습니다(`tier_for`는 지웠습니다).

## 10a. 협업 문서 (S)

한 커널(=파일)에 여러 클라이언트가 동시에 붙습니다. VS Code 확장, IntelliJ, ash, Ember 대화 화면, 에이전트가 함께 붙을 수 있습니다. 2025 설계의 셀 동기화, 셀 잠금, 포커스, 실행 알림, 알람을 이어받습니다(`설계초안/`의 WS 명세). 2025 WebSocket 동기화 자체도 되살립니다(FR-S9, 사용자 결정 2026-10-03). 커널이 이 상태를 들고 있습니다. 매니저는 언제든 사라질 수 있고, 같은 파일에 서로 다른 매니저(로컬 임시 매니저와 전용 매니저)로 붙은 클라이언트도 같은 상태를 봐야 하기 때문입니다.

### FR-S1 공유 문서 상태 — `Done`
커널은 파일을 파싱한 문서(셀 목록)를 메모리에 두고 문서 버전 `doc_version`을 관리합니다. `doc_version`은 셀 생성·수정·삭제·이동과 바깥 편집으로 다시 읽기(`doc.reloaded`)에서만 1 늘어나고, 잠금·해제·충돌 표시·접속자 이벤트에서는 늘지 않습니다(그 이벤트들도 현재 `doc_version`을 담습니다, PROTOCOL §4). 셀마다 커널 수명 동안 바뀌지 않는 `cell_id`를 둡니다. 파일에 `# @id`가 있으면 그 값을 쓰고, 없으면 `c_<hex>`를 만들되 파일에는 쓰지 않습니다. 첫 동기화 스냅숏(`GET /kernels/{id}/document`)에는 셀(`cell_id`, 셀별 `version`, 소스, 최신 출력), 잠금, 접속자, `doc_version`, 그리고 `seq`가 함께 들어 있습니다. `seq`는 **스냅숏에 이미 반영된 마지막 이벤트의 번호**이고, 클라이언트는 `since=seq`로 구독해 `seq`보다 큰 이벤트만 적용합니다. 커널은 상태 변경·이벤트 발행·스냅숏을 한 잠금 안에서 하므로, 스냅숏과 경쟁한 편집은 빠지지도 두 번 적용되지도 않습니다. 셀의 `source`는 파서가 낸 본문 그대로(다음 표식 앞의 빈 줄 포함)이고, `type`은 정규 타입, `raw_type`은 표식에 쓰인 타입 원문(없으면 `null`)입니다.
- 수용 기준: 두 클라이언트가 같은 스냅숏을 받은 뒤 한쪽이 편집하면, 다른 쪽은 이벤트만으로 같은 문서 상태에 도달합니다(셀 순서, 소스, 버전이 같음).
- 테스트: `test_fr_s1_snapshot_plus_events_converge`, `test_fr_s1_snapshot_racing_edits_is_exact`, `test_fr_s1_doc_version_bumps_only_on_content`, `test_fr_s1_s2_s3_s5_s8_two_clients_edit_converge_save_and_run` (실제 커널 프로세스)
- 상태 메모: 커널의 `doc.snapshot`과 `doc.*` 이벤트를 검증했습니다. 스냅숏에 셀별 최신 출력을 합치는 일(`cell.*` 이벤트의 `cell_id`와 실행 기록으로)은 매니저가 맡고, Rust `test_fr_s1_document_combines_snapshot_and_outputs`, `test_fr_s1_snapshot_cells_find_their_outputs_after_a_move`(`darkpyonix/manager/crates/dpx-server/tests/collab.rs`)가 검증합니다.

### FR-S2 셀 편집 — `Done`
셀 생성(위치는 `after`/`before` `cell_id`, 둘 다 없으면 문서 끝에 붙임; 타입, 제목, 소스, 메타데이터), 소스·타입·제목·메타데이터 수정, 삭제, 이동을 지원합니다. 수정은 `base_version`(그 셀의 버전)을 받고, 다르면 `409 conflict`와 현재 셀을 돌려줍니다. 다른 클라이언트가 잠근 셀의 수정·삭제는 `409 locked`입니다. 편집마다 `doc.cell.*` 이벤트를 모든 구독자에게 보내고, 이벤트에는 누가 했는지(`by`)가 들어갑니다. 편집·잠금·접속자 요청은 클라이언트가 고른 `request_id`(1–64자)를 받을 수 있고, 그 요청으로 생긴 이벤트에 그대로 돌아옵니다. 같은 `client_id`를 쓰는 두 창이 자기 편집을 구별하는 데 씁니다(HTTP 헤더 `X-DarkPyonix-Request`).
- 수용 기준: 버전이 맞지 않는 수정은 거절되고 문서는 바뀌지 않습니다. 생성·수정·삭제·이동이 이벤트로 퍼집니다.
- 테스트: `test_fr_s2_edit_ops_and_version_conflict`, `test_fr_s2_cells_source_type_title_and_append`, `test_fr_s2_request_id_is_echoed`, `test_fr_s1_s2_s3_s5_s8_two_clients_edit_converge_save_and_run`

### FR-S3 셀 잠금 — `Done`
편집을 시작하는 클라이언트는 그 셀을 잠급니다(2025 설계의 `start_typing`). 잠금은 셀마다 하나이고 `locked_by`(클라이언트), 사용자 이름, `locked_at`, `last_activity`를 가집니다. 잠근 클라이언트가 수정할 때마다 `last_activity`가 갱신됩니다. 잠금은 세 경우에 풀립니다. 잠근 클라이언트가 해제할 때(최종 소스를 함께 보낼 수 있음, 2025 `cell_unlocked_with_code`), 3분 동안 활동이 없을 때, 그 클라이언트가 접속을 끊을 때입니다. 잠금과 해제는 `doc.lock`/`doc.unlock` 이벤트로 퍼집니다.
- 수용 기준: 잠긴 셀을 다른 클라이언트가 잠그면 `409 locked`와 `locked_by`를 받습니다. 3분 무활동 뒤에는 자동으로 풀립니다(테스트에서는 시간을 줄임). 접속이 끊긴 클라이언트의 잠금도 풀립니다.
- 테스트: `test_fr_s3_lock_exclusive_idle_release_and_disconnect`, `test_fr_s1_s2_s3_s5_s8_two_clients_edit_converge_save_and_run`

### FR-S4 접속자, 포커스, 커서 — `Done`
클라이언트는 접속할 때 `client_id`(기기마다 고유)와 `nickname`(기기 이름, 2025 `?nickname=`)을 알립니다. 사용자 이름과 아바타는 토큰에서 정해지고, 없으면 클라이언트가 준 값을 씁니다. 접속자 목록은 다음을 담습니다: 사용자, 기기, 권한, 포커스한 셀(`focused_cell_id`, `focused_at`), 커서(`cell_id`, `line`, `column`, 선택 범위). 포커스, 블러, 커서 변경은 `presence.update` 이벤트로 퍼집니다(커서는 클라이언트마다 초당 최대 20회로 합칩니다). 이벤트 스트림이 끊기고 30초가 지나면 그 클라이언트는 `presence.leave`가 됩니다.
- 테스트: `test_fr_s4_presence_focus_cursor_and_leave`, `test_fr_s4_presence_and_leave_release_locks_through_kernel`, `test_fr_s4_sse_presence_heartbeat_survives_a_steady_event_stream`(이벤트가 쉬지 않고 와도 넘겨받은 SSE가 접속하자마자, 그리고 10초마다 접속을 갱신함)
- 상태 메모: 커널 쪽(`presence.update`/`presence.leave`, 30초 유예)을 검증했습니다. 지금은 이벤트 스트림이 열려 있는 동안 매니저가 약 10초마다 `presence.update` 하트비트를 보냅니다(Rust `test_fr_s4_event_stream_with_client_id_heartbeats_presence`). 스트림 넘김(FR-M6) 뒤에는 커널이 넘겨받은 스트림으로 접속 여부를 직접 알므로 하트비트가 필요 없습니다. 스트림이 닫히고 30초 뒤 `presence.leave`입니다(PROTOCOL §3.7.5, 구현 대기 #47).

### FR-S5 디스크 파일과의 동기화 — `Done`
- 클라이언트 편집은 300ms 디바운스 뒤 파일에 원자적으로 저장합니다(FORMAT 직렬화, 손대지 않은 셀은 바이트 그대로).
- 바깥에서 파일이 바뀌면(에이전트의 Edit 도구, `git checkout`, 다른 편집기) 커널이 1초 안에 알아채고 다시 파싱합니다. 파일이 0.1초 동안 그대로일 때만 읽습니다 [leader 승인] (darkpyonix leader, 2026-12-28, #203). 파일을 제자리에서 쓰는 프로그램은 먼저 파일을 비우므로, 그 사이를 읽으면 셀이 모두 지워진 것으로 보이고 셀 ID와 아직 저장하지 않은 편집을 잃기 때문입니다(#203). 그동안 커널도 그 파일에 저장하지 않습니다. 실행 바로 앞의 저장은 기다리지 않습니다. 셀을 `cell_id` → `source_sha256` → 순서로 맞추고 `doc.reloaded` 이벤트를 보냅니다.
- 그때 잠긴 셀이 바깥에서도 바뀌었으면, 잠근 쪽의 내용을 지우지 않습니다. 그 셀을 `conflict`로 표시하고 두 버전을 모두 이벤트에 담습니다. 잠근 클라이언트가 해제하거나 다시 수정하면 충돌이 풀립니다.
- 수용 기준: 커널이 붙어 있는 동안 파일을 밖에서 고치면 모든 클라이언트에 반영됩니다. 클라이언트 편집이 파일에 저장되고, 고치지 않은 셀의 바이트는 그대로입니다.
- 테스트: `test_fr_s5_external_edit_reloads_and_locked_cell_conflicts`, `test_fr_s5_a_file_still_being_written_is_not_reloaded_or_overwritten`, `test_fr_s5_client_edit_is_saved_byte_exact`, `test_fr_s1_s2_s3_s5_s8_two_clients_edit_converge_save_and_run`

### FR-S6 실행한 사람 표시 — `Done`
`run.queued`, `run.started`, `run.finished`, `cell.*` 이벤트와 실행 기록 메타데이터에 실행을 요청한 클라이언트(`started_by`: client_id, 사용자, 기기)를 넣습니다. 인터럽트하면 `interrupted_by`도 넣습니다(2025 `execution_started.started_by`, `execution_interrupted.interrupted_by`). 셀을 실행하는 요청에는 `cell_ids`를 쓸 수 있습니다(인덱스 `cells`와 둘 중 하나). `run.started`는 `cells`와 나란한 `cell_ids`를, `cell.*`·`output`·`output.clear`는 공유 문서의 `cell_id`를 담아, 실행 중에 셀이 옮겨져도 출력이 맞는 셀로 갑니다.
- 테스트: `test_fr_s6_runs_are_attributed`, `test_fr_s6_run_and_output_events_carry_cell_ids`, `test_fr_s6_output_clear_carries_cell_id`

### FR-S7 알람 — `Done` (2025 알람 필드 복구, 구현됨 #47, #49, develop CI 실행 42320659374 통과)
SSE를 계속 붙잡을 수 없는 클라이언트(모바일 백그라운드, 웹훅 대체)를 위해 롱폴링을 둡니다. `GET /kernels/{id}/runs/{run_ref}/wait?timeout=`는 그 실행이 끝나면 바로, 아니면 `timeout`(기본 60초, 최대 300초) 뒤에 돌려줍니다. 응답은 끝났을 때 실행 요약, 아직이면 `status: running`과 진행 정보이고, 다시 부를 때 쓸 `next` 정보가 들어 있습니다(2025 `executions/{cell_id}/wait`의 timeout·재폴링 모델). 실행이 끝나면 `run.finished` 이벤트가 모든 구독자에게 가므로, Ember는 이 이벤트로 휴대폰 푸시를 보냅니다.
- 2025 알람 필드(복구, 구현됨 #49): 요청은 `client_id`와 `poll_sequence`(기본 1)를 받고, 응답은 `poll_sequence`, `next_poll_sequence`, `auto_repoll {enabled, next_poll_url, recommended_delay, max_polls}`를 담습니다. `poll_sequence`가 `max_polls`(2025 값 100)를 넘으면 `429 poll_limit_exceeded`(2025 `POLL_LIMIT_EXCEEDED`)입니다.
- 테스트: `test_fr_s7_wait_returns_on_finish_or_timeout`, `test_fr_s7_wait_carries_2025_poll_fields`, `test_fr_s7_poll_limit_exceeded_is_429`(`tests/test_fr_s9_ws.py`, 커널 쪽), Rust `test_fr_s7_wait_carries_2025_poll_fields`, `test_fr_s7_wait_past_the_poll_limit_is_refused_before_the_kernel`
- 넘김: 이 롱폴링은 매니저가 인증한 뒤 커널에 넘깁니다(FR-M6, `kind: "wait"`). 커널이 응답과 `next` 정보를 직접 씁니다(#47, `test_fr_m6_wait_is_handed_off_with_its_run_ref`, `test_fr_m6_wait_over_http2_is_pumped_to_the_kernel`). 넘기지 않는 백엔드에서 `poll_sequence`가 `max_polls`(100)이면 `auto_repoll.enabled`는 거짓입니다(다음 폴링은 `429`).
- 상태 메모: 커널의 `runs.wait`(끝나면 바로, 아니면 `timeout` 뒤)와 매니저의 넘김 경로를 검증했습니다. Rust `test_fr_s7_wait_returns_on_finish_or_timeout`(`darkpyonix/manager/crates/dpx-server/tests/collab.rs`)가 검증합니다.

### FR-S8 권한 — `Done` (사용자 결정 2026-10-03·2026-10-04, 구현됨 #49, develop CI 실행 42320659374 통과)
셀 편집(FR-S2)과 잠금(FR-S3)은 `edit`, 실행과 인터럽트는 `execute`, 접속자 표시와 포커스(FR-S4)는 `read`가 있어야 합니다(FR-A3). 실행과 코드 수정은 다른 능력입니다. 사용자(2026-10-04): "실행 권한이랑 코드 수정 권한은 다른거야." 이 검사는 매니저만 합니다. 커널은 능력을 검사하지 않고 `forbidden`을 내지 않습니다(INTENT D5, D18). 사용자(2026-10-03): "커널 매니저가 이미 권한 검사를 하고 넘겨줬는데 커널이 왜 검증해야 할게 많나".
- 수용 기준: `edit`이 없는 토큰의 셀 수정·잠금은 매니저가 `403`으로 거절하고 커널에 닿지 않습니다. `execute`만 있고 `edit`이 없는 토큰도 마찬가지입니다. 커널에 `capabilities: ["read"]` 클라이언트로 `doc.cell.update`를 직접 보내도 커널은 권한 오류를 내지 않습니다.
- 테스트: Rust `test_fr_s8_edit_is_checked_by_the_manager`, `test_fr_s8_execute_does_not_grant_edit`, Python `test_fr_s8_kernel_does_not_check_capabilities`(`tests/test_fr_s_collab.py`). 커널 쪽 검사 `test_fr_s8_edit_and_lock_need_editor`는 지웠습니다(#49).

### FR-S9 2025 WebSocket 동기화 — `Done` (사용자 결정 2026-10-03, 구현됨 #49, #123, develop CI 실행 42320659374 통과)
INTENT D19, PROTOCOL §5. 사용자 결정: "원 설계대로 복구". `GET /api/ws/kernels/{kernel_id}?token=&nickname=&client_id=`(2025 `/ws/kernels/{kernel_id}?token={token}`)는 매니저가 토큰과 권한을 확인한 뒤 커널에 넘깁니다(FR-M6). 커널은 `101`로 업그레이드하고 2025 메시지를 주고받습니다.
- 받는 메시지: `request_code` → `code_data`, `request_history` → `history_data`, `request_locks` → `locks_data`, `start_typing` → 잠금과 `cell_locked`, `cell_focus` → `other_user_focus`, `cell_blur` → `other_user_blur`(2025에 송신 메시지가 없어 더함).
- 보내는 메시지: 위 응답과 `users_focus_data`(접속 직후), `cell_unlocked_with_code`, `execution_started`, `execution_output`, `execution_complete`, `execution_error`, `execution_interrupted`. 2025 이름이 없는 이벤트는 `{"type": "event", "event": …}`로 그대로 싣습니다.
- 2025 메시지의 `user_id`는 커널이 쓰지 않습니다. 누구인지는 매니저가 붙인 라벨(`client_id`, `user`, `nickname`)로 정합니다.
- 능력 집합으로 거릅니다(FR-K9). `history`가 없으면 `history_data`가 빈 목록이고 `execution_output`과 출력이 담긴 필드를 받지 않습니다. `read`가 없으면 `code_data`의 `source`가 비어 있습니다. `edit`이 없으면 `start_typing`은 잠그지 않고 `{"type": "error", "error": "INSUFFICIENT_PERMISSION"}`를 돌려받습니다.
- 편집, 잠금 해제(최종 소스), 실행, 인터럽트는 2025처럼 REST(매니저)이고, 결과는 WebSocket으로 퍼집니다.
- 수용 기준: 두 클라이언트가 WebSocket으로 붙은 뒤 한쪽이 `start_typing`하면 다른 쪽이 `cell_locked`를 받고, REST로 잠금을 풀며 소스를 보내면 `cell_unlocked_with_code`를 받습니다. REST로 실행하면 두 쪽 모두 `execution_started`, `execution_output`, `execution_complete`를 받습니다. 매니저를 `SIGKILL`로 죽여도(평문 연결) 다음 실행의 메시지가 옵니다. `history`가 없는 클라이언트는 출력을 받지 않습니다. `edit` 없이 `execute`만 가진 클라이언트의 `start_typing`은 `INSUFFICIENT_PERMISSION`입니다.
- 테스트(`tests/test_fr_s9_ws.py`): `test_fr_s9_ws_initial_sync_code_history_locks`, `test_fr_s9_ws_typing_locks_and_unlock_with_code`, `test_fr_s9_ws_focus_and_blur_reach_other_users`, `test_fr_s9_ws_execution_broadcast`, `test_fr_s9_ws_execution_error_message`, `test_fr_s9_ws_unmapped_events_are_wrapped`, `test_fr_s9_ws_survives_manager_kill`, `test_fr_s9_ws_without_history_gets_no_outputs`, `test_fr_s9_ws_without_read_gets_no_code`, `test_fr_s9_ws_without_read_gets_no_code_in_reload_and_conflict`, `test_fr_s9_ws_typing_needs_edit`, 프레임 시험 `test_fr_s9_frame_reader_*`, `test_fr_s9_idle_connection_is_closed_and_pings_are_sent`; Rust `test_fr_s9_ws_route_hands_the_upgrade_to_the_kernel_with_the_label`, `test_fr_s9_ws_needs_read_and_a_valid_token`
- 셀 맵핑(K2, 사용자 결정 2026-10-25): `history_data`의 `cell_id`와 `code_data`의 `execution_count`는 FR-R4와 같은 규칙(`id` → `source_sha256` → `index`, 기록 하나는 한 번만, `_document._map_run` 재사용)으로 실행 기록과 지금 문서의 셀을 맞춥니다. 셋 다 안 맞으면 `cell_id`는 `null`이고, 해시가 다르면 `history_data` 항목에 `stale: true`가 붙습니다. 사용자(2026-10-25): "K2 니가 원하는대로 하고 나중에 문제가 생기면 내가 수정요청 할게". 선택을 맡긴 결정이라 [user, 2026-10-25]입니다(리더가 권장안을 골랐습니다). 테스트(`tests/test_fr_s9_cell_matching.py`): `test_fr_s9_match_inserted_cell_above_keeps_ids`, `test_fr_s9_match_by_hash_when_ids_are_absent`, `test_fr_s9_match_edited_cell_falls_back_to_index_and_is_stale`, `test_fr_s9_match_stale_index_match_lands_on_the_cell_now_there`, `test_fr_s9_match_no_cross_matching_of_ids`, `test_fr_s9_match_record_names_another_cell_is_not_index_matched`, `test_fr_s9_history_survives_a_cell_inserted_after_the_run`
- 구현 메모(#49): `history_data`의 `cell_id`와 `code_data`의 `execution_count`는 K2 규칙으로 맞춥니다(위 항목). `execution_interrupted`는 `interrupted_by`가 `run.finished`에서야 정해져서 그때 보냅니다. 오너 결정(2026-10-25, "K1/K2 -- 우리 웹 소켓으로 하나?, K5 -- 실제 구현까지 보류 | 외 전부 추천대로"): `execution_interrupted`는 `run.finished` 시점에 보내는 것으로 확정합니다(K3). 클라이언트에는 실제로 멈춘 사실이 중요하고, 요청 즉시 한 번 더 보내면 알림이 중복됩니다. K1(TLS 위 WebSocket 시험)은 소유자가 "K1 검증하는데 얼마 안걸리면 넣고 아니면 빼."(2026-10-25)라고 해서 HTTP/1.1만 넣었습니다(아래 상태 메모). K2는 위 사용자 결정(2026-10-25, 이후)으로 정해졌습니다.
- 상태 메모: 커널 쪽(Python)은 구현·검증됐습니다. Rust 매니저(경로, 토큰, 라벨)는 CI에서 검증합니다. TLS(HTTP/1.1)로 오는 WebSocket은 매니저가 `hyper::upgrade`로 업그레이드된 연결을 소켓쌍에 양방향으로 이어 줍니다(`pump_response`). 시험 `test_fr_s9_ws_over_tls_http1_upgrade_exchanges_frames_and_closes`(`tests/ws_tls.rs`, 가짜 커널)가 101, 프레임 왕복, 닫기를 봅니다. 실제 Python 커널 뒤의 TLS는 `test_fr_s9_ws_over_tls_real_kernel_history_typing_and_revocation`(`darkpyonix/manager/crates/darkpyonix/tests/ws_tls_real.rs`)이 봅니다. 시험 안에서 만든 자체 서명 인증서로 전용 매니저를 HTTPS로 띄우고, 커널이 소켓쌍 펌프 위에서 직접 `101`을 답하며(받아들임 키 확인), 공유의 능력에 따라 `request_history`가 비거나 차고, `start_typing`이 `edit` 없이는 `INSUFFICIENT_PERMISSION`, `edit`이 있으면 `cell_locked`이며, 공유를 지우면 그 공유의 소켓만 닫히고 마스터 토큰의 소켓은 남는 것까지 확인합니다. 이 두 시험은 Unix와 Windows(`rust-windows`) 모두에서 돕니다(#49). HTTP/2 WebSocket(RFC 8441 확장 CONNECT)은 구현하지 않으며 지원하지 않습니다. HTTP/2 요청은 400으로 거절하고(`test_fr_s9_ws_over_http2_is_refused_without_reaching_the_kernel`) 클라이언트는 WebSocket에 HTTP/1.1을 씁니다(소유자 결정 K1, 2026-10-25: "K1 검증하는데 얼마 안걸리면 넣고 아니면 빼.").

## 10. 허브 (H)

**허브는 릴레이를 운영하지 않습니다(INTENT D23, 사용자 결정 2026-11-13: "릴레이 내가 운영 안할건데? 돈 없어. letify-link로는 부족해?").** 기기 사이 전송은 Ember가 정하고(Ember INTENT D36, SPEC FR-N2·FR-N5: 기본은 letify-link, iroh는 한 릴리스 동안 남음), 중계와 공인 주소 발견은 사용자의 메인 서버가 합니다. darkpyonix.dev에 남는 것은 랑데부(계정 범위의 pkarr 주소 디렉터리, FR-H2), 로그인(GitHub 계정과 기기 등록, FR-H1·FR-H6), ash 호스팅(메인 페이지와 노트북 보관, FR-H12~H19)이고, 모두 Cloudflare 무료 한도 안에서 돕니다. 기기 ID는 기기의 ed25519 공개 키(소문자 hex 64자)입니다. iroh 엔드포인트 ID와 letify-link 노드 ID가 같은 값이라, 전송이 바뀌어도 기기 등록은 그대로입니다.

(2026-11-13까지의 글) 전송은 iroh 1.x로 정했습니다(PROJECT Q1, 2026-10-03, 조건부). 그래서 허브는 iroh가 이미 쓰는 프로토콜(pkarr 릴레이 HTTP)을 그대로 받습니다. 이 형식은 letify-link의 주소 레코드도 그대로 싣습니다.

**호스트 역할 분담(INTENT D15와 그 개정, 2026-10-03 제안, 개정은 2026-10-05 승인).** darkpyonix.dev의 DNS는 Cloudflare이고, 허브는 가벼운 부분을 Cloudflare Workers에서 돌립니다(사용자 결정). 릴레이 호스트는 두지 않습니다(INTENT D23). 동적 기능은 서브도메인에 두고, 루트는 그것을 띄우는 정적 메인 페이지입니다. 프로젝트 가이드는 지금처럼 `darkpyonix.dev/<저장소>/`에 있습니다(FR-H12).

| 호스트 | 구현 | 맡는 일 |
|---|---|---|
| `https://darkpyonix.dev/` | 정적 메인 페이지: darkpyonix-ash 웹 빌드, 조직 GitHub Pages 사이트 `DarkPyonix/DarkPyonix.github.io` | 랜딩, ash 웹 앱, 노트북 페이지(FR-H16, FR-H17), 공유 링크 페이지(FR-H4), 기기 승인 페이지(FR-H1), Flathub 검증 파일(FR-H7). 서버 코드와 쿠키가 없습니다 |
| `https://darkpyonix.dev/<저장소>/` | 각 저장소의 GitHub Pages 프로젝트 사이트 | 프로젝트 가이드(예: `/dioxus-compose/`). 허브의 일이 아니고, 메인 페이지와 경로가 겹치지 않게만 합니다(FR-H12) |
| `https://api.darkpyonix.dev` | Cloudflare Worker `darkpyonix/hub/worker/` (TypeScript, D1, R2, Cron) | GitHub 로그인(FR-H6, FR-H13), 기기 등록(FR-H1), 주소 디렉터리(FR-H2), 공유 해석(FR-H4), 이름과 ACME TXT(FR-H5), 설정 발견(FR-H8), 노트북 보관(FR-H14~H19) |

- API Worker는 `api.darkpyonix.dev`에만 붙습니다(custom domain). apex(`darkpyonix.dev`)는 지금처럼 GitHub Pages를 가리킵니다(DNS only). `relay.darkpyonix.dev` 레코드는 만들지 않습니다(INTENT D23). 옛 릴레이 호스트와 Worker의 릴레이 연산은 #129에서 걷어 냈습니다.
- Worker의 부하: iroh `PkarrPublisher`는 5분마다(그리고 주소가 바뀔 때) 다시 올립니다. 기기 10대면 하루 약 3,000번의 `PUT /pkarr`와 그만큼의 D1 쓰기 두 번이고, 요청마다 ed25519 검증 한 번과 D1 질의 몇 개입니다. Workers 무료 한도(하루 10만 요청, D1 쓰기 10만)의 몇 % 수준이라 "가볍다"는 조건을 만족합니다. **허브는 Cloudflare 무료 한도(Workers Free, D1·R2 무료 한도) 안에서 돕니다(INTENT D23).** 유료 플랜을 전제로 하지 않습니다. 주의: Ember의 letify-link 랑데부는 지켜보는 상대마다 pkarr 우편함을 1.5초마다 읽어(`GET /pkarr/{key}`, 짝 하나에 하루 57,600번) 기기 둘만으로도 하루 요청 한도를 넘습니다. 요청 예산과 그것을 지킬 변경은 #132에서 정해 여기에 적습니다.
- 언어는 TypeScript입니다. 근거는 INTENT D15에 있습니다.

**이행 메모(D15 개정, 2026-10-05 승인).** 저장소 기준으로 Worker는 아직 배포되지 않았습니다(`wrangler.toml`의 `database_id`가 자리표시값). 그래서 옛 apex API와의 호환 기간은 두지 않고, 개정이 2026-10-05 승인되어 한 번에 바꿉니다.

| 이미 만든 것 | 바뀌는 것 |
|---|---|
| Worker 라우트 `darkpyonix.dev`(custom domain), 변수 `PUBLIC_URL` | 라우트 `api.darkpyonix.dev`, 변수 `API_URL`·`FRONT_URL`(FR-H8). R2 바인딩 `NOTEBOOKS`와 마이그레이션 `0007_notebooks.sql` 추가 |
| FR-H4 자리표시 뷰어(`darkpyonix/hub/worker/public/ash/`, `GET /ash/`, `GET /s/{share_id}`), `/link` HTML 페이지 | Worker의 정적 자산과 HTML 페이지를 걷어 내고 메인 페이지(darkpyonix-ash)로 옮김. 계약에서 `/ash/`, `/s/{share_id}`, `/link`, `/.well-known/org.flathub.VerifiedApps.txt` 연산을 뺌 |
| 쿠키 `__Host-dp_session`, `__Host-dp_oauth`(apex) | 같은 이름으로 `api.darkpyonix.dev`에. 출처 검사는 `FRONT_URL` 기준(FR-H13). 배포 전이라 옮길 세션이 없음 |
| GitHub OAuth App 콜백 `https://darkpyonix.dev/auth/callback` | `https://api.darkpyonix.dev/auth/callback`, `return_to`는 프런트 경로(FR-H6 개정) |
| Ember의 기본 허브 URL `https://darkpyonix.dev`(darkpyonix-ember `hub/src/config.rs` `DEFAULT_HUB_URL`과 그 시험들) | `https://api.darkpyonix.dev`. 그 뒤의 주소는 모두 `GET /config`(FR-H8)에서 읽음 |
| 조직 Pages `DarkPyonix.github.io`(CNAME `darkpyonix.dev`, 지금 `README.md`·`CNAME`뿐), apex의 GitHub Pages A/AAAA 레코드 | 저장소와 DNS는 그대로. darkpyonix-ash CI가 그 저장소 `main`에 빌드 결과를 커밋함(배포 키 하나). 프로젝트 가이드 주소는 바뀌지 않음(FR-H12) |

계약은 [api/hub.openapi.yaml](api/hub.openapi.yaml) 하나입니다. 옛 릴레이 호스트가 답하던 연산은 #129에서 지웠습니다(INTENT D23). Worker 테스트가 Worker의 모든 연산이 문서의 상태 코드로만 답하고 Worker의 라우트와 문서의 연산이 정확히 같음을 확인합니다(`test_hub_every_operation_answers_with_a_documented_status`, `test_hub_every_worker_route_is_documented_and_vice_versa`).

전송 계층 교체 가능성: 허브가 전송에 묶이는 곳은 주소 레코드 형식(pkarr 서명 패킷)뿐입니다. 그 패킷은 iroh의 `_iroh` 레코드도 letify-link의 주소 레코드와 중계 제안 우편함(Ember FR-N2)도 싣고, 허브는 서명과 형식만 검사합니다. 계정, 기기 등록, 공유, 이름은 "ed25519 공개 키 하나 = 기기"라는 가정만 씁니다. iroh에서 letify-link로 바뀌어도(Ember D36) 허브가 바꿀 것은 릴레이 연산을 걷어 내는 것뿐입니다(#129).

**인증 모델.** 계정은 GitHub 사용자입니다(FR-H6). 사람은 브라우저에서 GitHub로 로그인해 `api.darkpyonix.dev`의 호스트 전용 세션 쿠키(`__Host-dp_session`)를 받고(프런트는 자격 증명을 실은 CORS 요청으로 씁니다, FR-H13), 기기는 기기 링크(FR-H1)로 계정에 들어와 기기 토큰을 받습니다. "계정 권한"은 로그인한 세션 또는 그 계정의 `main_server` 기기 토큰입니다. 단, `main_server` 역할을 들이는 승인(메인 서버 바꾸기 포함, FR-H1)은 세션만 할 수 있습니다. 토큰과 세션 ID는 SHA-256 해시로만 저장하고, GitHub 액세스 토큰은 사용자 정보를 한 번 읽은 뒤 바로 폐기(revoke)하며 저장하지 않습니다. 쿠키로 인증한 쓰기 요청은 `Origin`이 프런트(`https://darkpyonix.dev`)가 아니면 403입니다(FR-H13). 사용자 이름 서브도메인(`<name>.darkpyonix.dev`, FR-H5)은 같은 사이트이지만 남의 서버이므로 신뢰하지 않습니다. 자격 증명 오류(401)의 본문은 `{"error": <설명>, "code": <코드>}`이고, `code`는 `device_removed`(지운 기기의 토큰. 다시 시도해도 소용없으니 기기는 토큰을 버리고 사용자에게 알립니다) 또는 `invalid_credentials`(없거나 모르는 토큰·세션)입니다. 상태 코드는 둘 다 401입니다. 410은 자원이 사라졌다는 뜻이지 자격 증명이 틀렸다는 뜻이 아니고, 401을 유지하면 "401이면 다시 인증"하는 기존 클라이언트가 그대로 동작합니다(FR-H1). OpenAI 로그인("Sign in with ChatGPT")과 ChatGPT 플랜 사용은 허브 기능이 아니고, 사용자가 직접 띄운 ember server가 합니다(PROJECT Q2).

### FR-H1 기기 등록 — `Done` [provisional] (구현됨 #21, #129. 수용 기준 전부를 Worker 시험이 확인하고, 실제 기기 키의 서명은 Rust 벡터로 확인: 로컬 `npm test` 133건 통과 2026-11-20)
기기는 자기 ed25519 공개 키(iroh 엔드포인트 ID, letify-link 노드 ID와 같은 값)로 계정에 들어옵니다. 흐름은 OAuth 기기 인증(RFC 8628) 모양에 키 소유 증명을 더한 **기기 링크**입니다.
1. 기기가 `POST /device-links {endpoint_id, name, role}`로 요청하고 `link_id`, 사용자 코드(`BCDF-GHJK` 형식, 모음 없는 20글자), 챌린지, 만료(15분)를 받습니다.
2. 사람이 `https://darkpyonix.dev/link?code=<사용자 코드>`(프런트 페이지, FR-H12)를 열어 GitHub로 로그인한 상태에서 기기 이름·역할·엔드포인트 ID를 확인하고 승인하거나 거절합니다(`POST /link-codes/{user_code} {"approve": bool}`). 같은 계정의 메인 서버도 기기 토큰으로 승인할 수 있어서, 새 컴퓨터는 브라우저 없이 메인 서버(ember server)를 거쳐 들어올 수 있습니다. `computer` 기기 토큰으로는 승인할 수 없습니다(403). **`main_server` 역할을 요청한 링크는 로그인한 브라우저 세션만 승인할 수 있습니다.** 메인 서버의 기기 토큰으로 그런 링크를 승인하면 403이고(거절은 됩니다), 그래서 새어 나간 메인 서버 토큰 하나로 계정 권한을 가진 기기를 더 만들 수 없습니다. 사용자 코드는 짧으므로 코드 조회와 결정은 계정당 분당 30번으로 제한합니다(429). 링크 요청도 주소당 분당 30번입니다.
3. 기기는 `interval`마다 `POST /device-links/{link_id}/token`을 부르며, 매번 `darkpyonix-hub/v2/link\n<link_id>\n<challenge>`에 대한 자기 키 서명을 냅니다. 결정 전에는 202, 승인되면 한 번만 201과 기기 토큰, 거절되면 403입니다.
4. 다시 시작한 기기는 `GET /device-links/{link_id}`로 링크 상태(`pending`, `approved`, `denied`, `claimed`, `expired`)와 사용자 코드, 챌린지, 만료를 다시 읽습니다. 자격 증명은 필요 없습니다. `link_id`는 128비트 난수라 기기만 알고, 챌린지는 비밀이 아니며(서명에는 기기 키가 필요), 토큰은 이 응답에 없습니다. 만료된 링크는 시간마다 지워지므로 그 뒤에는 404입니다. `claimed`인데 기기가 토큰을 잃었다면 그 키는 지우고 다시 들입니다(FR-H11).

**역할 [provisional].** 기기의 역할은 셋입니다. 권한이 가장 좁은 쪽을 기본으로 둡니다.

| 역할 | 무엇 | 계정 권한 | 기기 지우기 | 이름(FR-H5) | 공유 게시(FR-H4) | 주소 게시·조회 |
|---|---|---|---|---|---|---|
| `main_server` | 사용자의 메인 서버(ember server). 계정에 하나 | 있음 | 자기 자신, `computer`, `client` | 가짐 | 됨 | 됨 |
| `computer` | 커널을 돌리는 다른 컴퓨터 | 없음 | 자기 자신만 | 못 가짐(403) | 됨 | 됨 |
| `client` | 남의 기기에 붙기만 하는 기기(휴대폰, 노트북의 ember 앱) | 없음 | 자기 자신만 | 못 가짐(403) | 안 됨(403) | 됨 |

로그인한 브라우저 세션은 계정의 어느 기기든 지울 수 있습니다. 메인 서버는 계정에 하나뿐이므로(아래) 메인 서버 토큰이 지울 다른 `main_server`는 없고, 메인 서버가 다른 기기로 넘어가는 것은 **바꾸기 승인**으로만 일어납니다. 그 승인은 `main_server` 링크 승인이라 세션만 할 수 있으므로, 새어 나간 메인 서버 토큰 하나로 진짜 메인 서버를 밀어내고 이름을 가져갈 수 없습니다. 메인 서버가 `computer`·`client`를 지우는 것은 그대로 둡니다(브라우저 없이 기기를 정리하는 것이 메인 서버의 역할이고, 그 기기들은 계정 권한이 없어 잃는 것이 적습니다).

`client` 링크는 `computer` 링크처럼 세션이나 메인 서버 토큰이 승인합니다. `client`가 공유를 게시하지 못하는 이유: 공유는 그것을 연 기기로 손님을 들이는 것(FR-H4)인데, 아무것도 서비스하지 않는 기기가 손님 통행권을 만들 이유가 없고, 잃어버리기 쉬운 휴대폰 토큰으로 할 수 있는 일을 줄입니다. 주소 게시는 허용합니다(상대가 휴대폰으로 되걸 수 있게). 역할은 링크로 정하고 바꾸지 않습니다. 바꾸려면 지우고 다시 들입니다(FR-H11). Ember의 실제 사용으로 확정할 때까지 `[provisional]`입니다.

**메인 서버는 계정에 하나 [Ember INTENT D3].** 메인 서버 한 대가 모든 대화·셸·계정을 가진다는 사용자 결정(darkpyonix-ember `docs/INTENT.md` D3, `[user]`)에 따라, 계정에는 지우지 않은 `main_server` 기기가 많아야 하나입니다.
- 메인 서버가 없는 계정에서는 `main_server` 링크를 보통처럼 `{"approve": true}`로 승인합니다.
- 메인 서버가 있는 계정에서 `main_server` 링크를 `{"approve": true}`로만 승인하면 409이고 `code`는 `main_server_exists`입니다. 승인하려면 **바꾸기**를 분명히 적습니다: `{"approve": true, "replace": "<지금 메인 서버의 endpoint_id>"}`. `replace`가 지금 메인 서버가 아니면(다른 기기이거나 메인 서버가 없으면) 409 `replace_mismatch`입니다. `replace`는 `main_server` 링크를 승인할 때만 쓰고, 거절이나 다른 역할의 링크에 붙이면 400입니다. 승인 화면이 무엇을 바꾸는지 보여 줄 수 있도록 `GET /link-codes/{user_code}`는 `main_server` 링크에 대해 계정의 지금 메인 서버(`current_main_server: {endpoint_id, name}`, 없거나 다른 역할의 링크면 `null`)를 함께 줍니다.
- 바꾸기는 새 기기가 토큰을 받을 때(3단계) 한 트랜잭션으로 일어납니다: 옛 메인 서버를 지우고(그 토큰은 401 `device_removed`, 지운 기기 목록에 나옴, 공유·주소 레코드는 지움), **옛 메인 서버의 이름(FR-H5)을 새 메인 서버로 옮기고**, 새 기기를 등록합니다. 이름을 옮기는 이유: 사용자의 주소(`https://<name>.darkpyonix.dev`)가 기계를 바꿔도 그대로 통해야 하기 때문입니다. 옛 메인 서버가 게시한 ACME TXT는 지우고, 새 메인 서버가 자기 키로 인증서를 다시 받습니다.
- 승인 뒤 받기 전에 계정의 메인 서버가 바뀌었으면(그사이 다른 `main_server` 링크가 먼저 받음) 받기는 409 `main_server_exists`이고 그 링크는 거절 상태가 됩니다. 계정당 하나는 D1의 부분 유일 인덱스(`role = 'main_server' AND revoked_at IS NULL`)가 보장합니다.
- 메인 서버를 지우면 계정에 메인 서버가 없어지고, 그 뒤의 `main_server` 링크는 `replace` 없이 승인합니다. 지운 메인 서버를 다시 들일 때도(FR-H11) 같은 규칙입니다.

기기는 계정 하나에만 속하고, 기기 목록과 조회는 같은 계정 안에서만 보입니다. 기기 이름은 `PATCH /devices/{endpoint_id} {"name": …}`로 바꿉니다(1~64자). 계정 권한이나 그 기기 자신만 바꿀 수 있고, 다른 `computer`/`client` 토큰은 403입니다. 기기를 지우면(위 표의 권한: 세션, `computer`·`client`를 지우는 메인 서버 토큰, 또는 그 기기 자신의 기기 토큰: 앱을 지우거나 계정에서 나갈 때 기기가 스스로 나갑니다) 그 키는 폐기되어 계정 주인이 다시 들이기 전에는(FR-H11) 그 계정에 다시 등록할 수 없고(다른 계정에는 그 계정의 승인으로 들어갈 수 있음), 그 기기의 이름·공유·주소 레코드가 지워집니다. 연결을 끊는 것은 허브가 아니라 그 기기를 들인 쪽입니다. 메인 서버와 다른 기기는 기기 목록 변경(FR-H9)이나 401 `device_removed`를 보고 그 키의 세션을 닫습니다(Ember FR-N3). (2026-11-13까지는 Worker가 릴레이 호스트에 `POST /admin/disconnect`를 보냈고, 이 호출은 #129에서 걷어 냅니다.)

**`online` [provisional, INTENT D23].** 기기 목록의 `online`은 릴레이 presence가 아니라 주소 레코드로 정합니다. 마지막으로 받아들인 `PUT /pkarr`(FR-H2)가 15분(게시 주기 5분의 세 배) 안이면 `online: true`이고, 그보다 오래되면 `false`입니다. 바뀔 때 FR-H9의 목록 판을 올립니다(게시가 `false`를 `true`로, 기기 목록 읽기와 매시 Cron이 낡은 `true`를 `false`로). 기기가 정말 닿는지는 허브가 알 수 없으므로, Ember는 자기 전송의 경로 상태를 따로 보여 줍니다. 구현되어 Worker 시험 `test_fr_h1_online_follows_address_record_freshness`가 확인합니다(#129).
- 수용 기준: 두 엔드포인트가 기기 링크로 등록되면 계정의 기기 목록에 두 엔드포인트 ID가 나옵니다. 다른 키의 서명이나 다른 메시지의 서명은 400입니다. 승인 전 폴링은 202, 거절된 링크는 403, 한 번 받은 링크를 다시 받으면 404입니다. 링크 상태 조회는 대기·승인·받음·거절·만료를 그대로 보여 주고, 모르는 링크는 404입니다. 메인 서버 토큰은 `computer` 링크를 승인하지만 `main_server` 링크의 승인은 403이고, 같은 링크를 세션은 승인합니다. 이미 등록된 키의 링크 요청은 409입니다(지운 키는 FR-H11). 기기 이름은 세션과 그 기기 자신이 바꾸고 다른 `computer` 토큰은 403, 빈 이름은 400입니다. `client`로 들어온 기기는 목록·주소 게시와 조회가 되고, 공유 게시·이름 예약·승인은 403입니다. 다른 계정에서는 그 기기가 보이지 않습니다(404). `computer` 기기 토큰으로 다른 기기를 지우면 403이고 자기 자신은 지울 수 있습니다(204). 메인 서버 토큰으로 `computer`를 지우고 자기 자신도 지울 수 있습니다(204). 메인 서버가 있는 계정에서 `replace` 없는 `main_server` 승인은 409 `main_server_exists`, 지금 메인 서버가 아닌 `replace`는 409 `replace_mismatch`, 거절이나 `computer` 링크에 붙인 `replace`는 400이고, 링크 코드 조회는 지금 메인 서버를 `current_main_server`로 보여 줍니다. `replace`로 승인하고 받으면 기기 목록의 `main_server`는 새 기기 하나이고, 옛 메인 서버의 토큰은 401 `device_removed`이며 지운 기기 목록에 `main_server`로 나오고, 그 이름은 새 메인 서버의 것이 되며 옛 ACME TXT와 공유는 지워집니다. 메인 서버가 없을 때 승인된 `main_server` 링크 둘 중 먼저 받은 것은 201, 나중 것은 409 `main_server_exists`이고 그 링크는 `denied`입니다. 지운 기기의 토큰은 401이고 `code`가 `device_removed`이며, 모르는 토큰은 401에 `invalid_credentials`입니다. 실제 기기 키의 서명이 받아들여지는 것은 Rust가 만든 벡터로 확인합니다: 고정 시드의 iroh `SecretKey::sign`(iroh-base)이 `darkpyonix-hub/v2/link\n<link_id>\n<challenge>`에 낸 서명 바이트(`darkpyonix/hub/worker/test/vectors/rust.json`, 만드는 프로그램은 `test/vectors/gen/`)를 그대로 `POST /device-links/{link_id}/token`에 내면 201이고, 한 비트를 바꾸면 400입니다. ed25519 서명은 결정적(RFC 8032)이라 같은 시드의 Ember `SecretKey::sign`과 letify-link `Identity`도 같은 바이트를 냅니다.
- 테스트(`darkpyonix/hub/worker/test/devices.test.ts`): `test_fr_h1_register_two_iroh_endpoints`, `test_fr_h1_link_shows_code_and_polls_pending_until_approved`, `test_fr_h1_registration_requires_key_possession`, `test_fr_h1_denied_link_is_refused`, `test_fr_h1_restarted_device_reads_its_link_status`, `test_fr_h1_main_server_approves_computers_but_a_computer_cannot`, `test_fr_h1_only_a_session_approves_a_main_server_link`, `test_fr_h1_devices_are_scoped_to_their_account`, `test_fr_h1_removed_device_is_revoked`, `test_fr_h1_removed_device_token_is_told_apart_from_a_bad_token`, `test_fr_h1_a_device_removes_itself_but_not_others`, `test_fr_h1_main_server_token_removes_computers_and_itself`, `test_fr_h1_client_role_joins_and_connects_but_cannot_share_or_name`, `test_fr_h1_rename_by_the_device_or_the_account`, `test_fr_h1_link_request_is_validated`, `test_fr_h1_a_second_main_server_needs_an_explicit_replace`, `test_fr_h1_replacement_removes_the_old_main_server_and_moves_its_names`, `test_fr_h1_only_the_first_of_two_approved_main_server_links_claims`. Rust 벡터(`test/vectors.test.ts`): `test_fr_h1_rust_device_key_signature_claims_the_token`

### FR-H2 주소 디렉터리와 발견 — `Agreed`
기기는 현재 주소를 자기 키로 서명한 pkarr 패킷으로 허브에 올리고, 같은 계정의 기기는 기기 ID만으로 서로의 주소를 찾습니다. 이것이 허브의 랑데부입니다(INTENT D23). 패킷에는 iroh 주소(`_iroh` TXT의 릴레이 URL과 직접 주소)나 letify-link의 주소 레코드와 상대별 중계 제안 우편함(Ember FR-N2)이 실립니다. 허브는 어느 쪽이든 서명, 형식, "더 새 것만"만 검사하고 내용을 해석하지 않습니다(JSON 조회는 `_iroh` 속성만 풀어 냄).
- 프로토콜: iroh의 pkarr 릴레이 HTTP 프로토콜을 그대로 씁니다. `PUT /pkarr/<z32 키>`로 올리고 `GET /pkarr/<z32 키>`로 받습니다. 본문은 `서명(64) || 타임스탬프 µs 빅엔디언(8) || DNS 패킷(최대 1000바이트)`이고, 서명 대상은 BEP 44 형식 `3:seqi<ts>e1:v<len>:<dns>`입니다(iroh-dns 1.3 `SignedPacket`). Worker는 이 형식과 DNS 응답 파싱(이름 압축 포함), `_iroh` TXT의 `relay=`/`addr=` 속성 해석을 TypeScript로 다시 구현합니다. 그래서 iroh의 기본 `PkarrPublisher`·`PkarrResolver`를 `https://darkpyonix.dev/pkarr?token=<조회 토큰>`에 그대로 붙일 수 있습니다. 쿼리 문자열에는 기기 토큰이 아니라 조회 전용 토큰만 넣습니다(NFR-H2). 같은 내용을 JSON으로 보는 `GET /devices/{endpoint_id}/addresses`도 둡니다.
- 받는 쪽 검사: 서명이 맞고, DNS 패킷이 파싱되고, 키가 폐기되지 않은 등록 기기이고, 타임스탬프가 저장된 것보다 큰 것만 받습니다(아니면 400/403/409). "더 새 것만"은 D1의 조건부 upsert 한 문장이라 동시 요청에도 원자적입니다. 너무 잦은 게시는 429입니다(Workers Rate Limiting, 키당 분당 30번). 조회의 빈도와 요청 예산은 아래 감시(watch)가 정합니다(#132).
- **감시(watch) 롱폴(#132, Ember #783과 합의 2026-11-13).** 기기가 같은 계정 기기들의 레코드를 키마다 따로 폴링하지 않도록, `GET /pkarr/watch?keys=<z32>,...&since=<ts>,...&wait=<초>`가 바뀐 레코드만 한 번에 냅니다.
  - 인증: `Authorization: Bearer`의 기기 토큰이나 세션. `?token=` 조회 토큰은 받지 않습니다(그것은 iroh의 기본 리졸버가 쓰는 `GET /pkarr/<z32>` 전용, NFR-H2).
  - `keys`: z32 키 1~`max_keys`(32)개, 중복 없음. `since`: 키마다 하나, 같은 순서. "더 새 것"은 pkarr 패킷 타임스탬프(레코드 본문 64..72바이트의 서명된 µs 값, BEP 44 seq)로 비교하고, 저장된 타임스탬프가 `since`보다 크면 바뀐 것입니다. 아무것도 없으면 `0`. 허브는 키마다 새 순번을 두지 않습니다. `wait`: 0~`max_wait`(25)초, 기본 0(바로 답하는 값싼 확인).
  - 200 `{"records":[{"key","timestamp","packet"}]}`: 바뀐 키만 담고, 하나라도 바뀌면 곧바로(처음 확인에서 이미 바뀌었으면 그때) 답합니다. `packet`은 `PUT /pkarr` 본문 그대로의 base64(`GET /pkarr/<z32>`와 같은 바이트), `timestamp`는 JSON 수입니다. 204: `wait` 안에 바뀐 것이 없음. 400 `bad_request`: 잘못된 z32, `keys`와 `since`의 길이 다름, `max_keys` 초과, 중복 키, 범위 밖 `wait`. 401: 토큰 없음·틀림, 기다리는 중에도 기기가 지워지면 `device_removed`(FR-H9와 같음). 404 `{"error":"not_found","keys":[...]}`: 호출자 계정의 살아 있는 기기가 아닌 키들(남의 것인지 없는 것인지는 말하지 않음). 기기이지만 아직 게시하지 않은 키는 받아들이고, 게시할 때까지 빠져 있을 뿐입니다. 429: 기기 토큰(세션은 계정)당 분당 6번.
  - "하나만 진행 중" 규칙은 두지 않습니다. Durable Object 없이 한 요청이 다른 요청을 끊으려면 감시마다 D1 쓰기가 필요하기 때문입니다. 새 감시는 옛 감시 옆에서 돌고, 옛 것은 자기 `wait`에 끝나며 클라이언트는 그 답을 버립니다.
  - 기다리는 법: 계정마다 `records_version`(한 행)을 두고, 받아들인 `PUT /pkarr`마다 같은 batch에서 올립니다(게시당 쓰기 하나 더). 롱폴은 2초마다 그 한 행만 다시 읽고(FR-H9의 `devices_version`처럼), 그것이 움직였을 때만 나열된 키를 읽습니다.
  - 예산(무료 한도: 하루 요청 10만, D1 행 읽기 500만): 쉬는 감시자 하나는 하루 요청 약 3,456번(25초마다 한 번), D1 행 읽기 약 4.1만(요청당 약 12). 감시자 다섯이면 요청 약 1.7만, 읽기 약 21만입니다. 게시는 자기 요청과 쓰기 둘을 더합니다. 루프 도는 감시자는 분당 약 2.4번이라 분당 6번 한도 안에 재시작 여유가 있습니다.
  - 발견: `GET /config`의 `pkarr_watch`(FR-H8). 없으면 허브에 감시가 없는 것이고, 클라이언트는 `GET /pkarr/<z32>` 적응형 폴링으로 돌아갑니다.
  - 수용 기준: 이미 바뀐 키는 처음 확인에서 바로 200으로 받고, 아무것도 안 바뀌면 `wait` 뒤 204, 기다리는 중의 게시가 감시를 깨워 그 레코드를 냅니다. 남의 키나 없는 키는 그 목록과 함께 404, 잘못된 매개변수는 400, 인증 없음과 `?token=`만 있는 요청은 401, 기다리는 중 지워진 기기는 401 `device_removed`, 분당 7번째는 429입니다. 쉬는 감시는 매 회차 계정 판 한 행만 읽고 레코드를 다시 읽지 않습니다.
  - 테스트(`darkpyonix/hub/worker/test/watch.test.ts`): `test_fr_h2_watch_returns_changed_records_at_once`, `test_fr_h2_watch_times_out_with_204`, `test_fr_h2_watch_wakes_on_a_publish`, `test_fr_h2_watch_refuses_foreign_or_unknown_keys_with_their_list`, `test_fr_h2_watch_validates_params`, `test_fr_h2_watch_needs_a_device_token_or_session`, `test_fr_h2_watch_ends_with_device_removed`, `test_fr_h2_watch_is_rate_limited`, `test_fr_h2_idle_watch_reads_only_the_version_row`
- 조회 범위: `GET`은 같은 계정의 기기 토큰이나 세션이 있어야 합니다. 조회가 공개되지 않으므로 기기는 직접 주소까지 올려도(`AddrFilter::unfiltered`) 공인 IP가 계정 밖으로 새지 않습니다.
- DNS 발견(iroh-dns-server, `_iroh.<z32>.<도메인>` TXT)은 쓰지 않습니다. DNS 질의에는 계정 범위를 걸 수 없고, 우리 기기는 모두 허브와 HTTPS로 말하므로 얻는 것이 없습니다.
- 수용 기준: 기기가 올린 패킷을 같은 계정의 기기가 `?token=<조회 토큰>`으로 바이트 그대로 받고, JSON 조회가 릴레이 URL·직접 주소·타임스탬프를 풀어 냅니다. 같거나 오래된 타임스탬프는 409, 등록되지 않은 키의 `PUT`은 403, 남의 키로 서명한 패킷은 400, 토큰 없는 `GET`은 401, 다른 계정의 `GET`은 404입니다. Rust 쪽이 만든 패킷 바이트도 받습니다: iroh-dns의 `EndpointInfo::to_pkarr_signed_packet`이 만든 릴레이 페이로드(`test/vectors/rust.json`, 이름 압축을 쓴 DNS 패킷)를 그대로 올리면 204이고, 조회가 같은 바이트를 돌려주며, JSON 조회가 그 릴레이 URL과 직접 주소 둘(IPv4, IPv6)을 풀어 냅니다. 두 실제 기기가 이 Worker를 거쳐 서로를 찾고 연결하는 것은 배포 후 연동 시험으로 확인합니다.
- 테스트(`darkpyonix/hub/worker/test/pkarr.test.ts`, `directory.test.ts`): `test_fr_h2_z32_round_trips_a_published_pkarr_key`, `test_fr_h2_z32_rejects_bad_length_alphabet_and_padding`, `test_fr_h2_z32_of_zero_and_ff_keys`, `test_fr_h2_verifies_an_iroh_style_record_and_decodes_addresses`, `test_fr_h2_rejects_a_tampered_or_foreign_packet`, `test_fr_h2_rejects_size_out_of_range_and_unparseable_dns`, `test_fr_h2_dns_parser_follows_compression_pointers`, `test_fr_h2_dns_parser_rejects_pointer_loops_and_truncation`, `test_fr_h2_publish_and_resolve_like_stock_iroh`, `test_fr_h2_only_newer_packets_replace_the_stored_one`, `test_fr_h2_directory_rejects_unregistered_and_foreign`, `test_fr_h2_unauthenticated_publishes_are_rate_limited`. Rust 벡터(`test/vectors.test.ts`): `test_fr_h2_rust_made_packet_is_stored_and_served_byte_for_byte`

### FR-H3 중계: 허브는 하지 않음 — `Done` (사용자 결정 2026-11-13, INTENT D23. 걷어 내기 #129, 수용 기준 전부를 Worker 시험이 확인: 로컬 `npm test` 2026-11-13 통과)
허브는 기기 사이 트래픽을 중계하지 않고, 릴레이·QAD·STUN 호스트를 운영하지 않습니다(사용자: "릴레이 내가 운영 안할건데? 돈 없어. letify-link로는 부족해?"). 기기 사이 중계와 공인 주소 발견은 사용자의 메인 서버가 맡고, 그 요구사항은 Ember에 있습니다(Ember INTENT D36, SPEC FR-N2: 메인 서버가 letify-link 중계 역할과 주소 관찰을 기본으로 켜고, 다른 기기는 허브의 메인 서버 주소 레코드에서 그 주소를 읽음).
- 허브가 연결을 위해 하는 일은 랑데부 하나입니다: 계정 범위의 pkarr 주소 디렉터리(FR-H2). letify-link의 중계 제안(어느 메인 서버로 붙을지와 짝 맞춤 토큰)도 그 서명 패킷의 우편함으로 오가며, 허브는 그 내용을 해석하지 않습니다.
- `GET /config`의 `relay_urls`는 계약에 남지만(INTENT D16) 언제나 빈 목록입니다(FR-H8). 허브는 자기 호스트에서 릴레이 주소를 만들어 내지 않습니다.
- 옛 설계(2026-10-03 ~ 2026-11-13, PROJECT Q9): `relay.darkpyonix.dev`의 VPS에서 iroh-relay와 QAD(UDP 7842)를 돌리고, 릴레이가 `POST /internal/relay/admit`로 Worker에 입장을 묻고 `POST /internal/relay/presence`로 `online`을 알리며, 기기를 지우면 Worker가 `POST /admin/disconnect`를 보냈습니다. 이 연산과 `darkpyonix/hub/server/`, 손님 릴레이 통행권, `RELAY_URL`·`RELAY_ADMIN_URL`·`RELAY_SHARED_SECRET`은 #129에서 그 시험(`test_fr_h3_relay_admits_registered_and_refuses_removed_devices`, `test_fr_h3_relay_callbacks_need_the_shared_secret`, `test_fr_h3_presence_marks_devices_online`, 릴레이 호스트의 `test_fr_h3_*`)과 함께 지웠습니다. `relay_passes` 표는 마이그레이션 `0010_drop_relay_passes.sql`이 지웁니다.
- 수용 기준: Worker의 라우트와 OpenAPI 어디에도 `/internal/relay/*`, `/admin/disconnect`, `/relay`, `/ping`, `/generate_204`(릴레이 호스트)가 없고, `servers: relay.darkpyonix.dev`인 연산이 없습니다. `GET /config`의 `relay_urls`는 `[]`입니다. 기기를 지워도 Worker는 바깥 호스트를 부르지 않습니다. 저장소에 `darkpyonix/hub/server/`와 `RELAY_*` 변수가 없습니다.
- 테스트: `test_fr_h3_worker_serves_no_relay_routes`, `test_fr_h3_device_removal_calls_no_outside_host`(`darkpyonix/hub/worker/test/shares.test.ts`), `test_fr_h3_config_advertises_no_relay`(`config.test.ts`). 라우트와 문서가 같음은 `test_hub_every_worker_route_is_documented_and_vice_versa`가 확인합니다.

### FR-H4 ash 호스팅과 공유 링크 — `Agreed` (브라우저가 기기에 닿는 부분은 `Draft`: PROJECT Q19, #130)
**개정(2026-11-13, INTENT D23).** 허브 릴레이가 없어져 손님 릴레이 통행권(`relay_url`, `relay_token`, `relay_token_expires_at`)은 `deprecated`이고 #129부터 내지 않습니다. 브라우저는 letify-link를 말하지 못하므로, 공유 링크를 연 브라우저가 NAT 뒤의 전용 매니저에 어떻게 닿는지는 사용자 결정 전입니다(PROJECT Q19, #130. 후보: 메인 서버의 공개 HTTPS/WSS 문(FR-H5 이름), WebRTC, WebTransport, 브라우저용 letify-link). 결정되면 `GET /shares/{share_id}`에 그 길의 주소를 필드로 더합니다(INTENT D16). 공유 게시·해석·내리기와 "토큰은 URL 조각이라 허브로 가지 않음"은 그대로입니다.

**개정(2026-10-03 제안, 2026-10-05 승인, D15 개정).** ash는 더는 이 Worker의 정적 자산(`/ash/`)이 아니라 루트 메인 페이지(FR-H12, darkpyonix-ash가 빌드해 조직 GitHub Pages로 배포)입니다. 공유 링크의 모양 `https://darkpyonix.dev/s/<share_id>#<token>`은 그대로이고, 그 페이지는 메인 페이지의 `404.html` 앱이 냅니다(HTTP 상태 404, 토큰은 그대로 남음, FR-H12). API(`POST /shares`, `GET`/`DELETE /shares/{share_id}`)는 `api.darkpyonix.dev`로 옮기고, Worker의 HTML 연산 `GET /s/{share_id}`와 `GET /ash/`는 계약에서 뺍니다. 프런트는 공유 페이지에서 `GET https://api.darkpyonix.dev/shares/{share_id}`(인증 없음, CORS)를 부르고, 없는 공유는 화면에서 "없는 공유"로 보여 줍니다. 아래 본문의 `/ash/`·`/s/` HTML 부분과 `test_fr_h4_viewer_pages_are_served`는 이 개정이 승인되면 darkpyonix-ash의 시험(FR-H12)으로 옮깁니다.

(개정 전 본문) `https://darkpyonix.dev/ash/`에서 공식 ash 뷰어를 Workers 정적 자산으로 호스팅하고(`darkpyonix/hub/worker/public/ash/`에 darkpyonix-ash 빌드 결과를 넣어 배포), 공유 링크 `https://darkpyonix.dev/s/<share_id>#<token>`을 그 공유를 연 기기로 이어 줍니다. 공유 토큰은 URL 조각(`#` 뒤)에 있어서 허브로 가지 않습니다. 권한 검사는 끝단의 전용 매니저가 합니다(FR-A3).
- 기기는 `POST /shares`로 자기 공유를 게시하고, 누구나 `GET /shares/{share_id}`로 그 공유를 연 기기의 엔드포인트 ID를 받습니다(2026-11-13 D23까지는 릴레이 URL과 10분짜리 손님 릴레이 통행권도 받았습니다. #129부터 내지 않음). `GET /s/{share_id}`는 ash 뷰어 페이지를 냅니다(뷰어가 배포되기 전까지는 자리표시 페이지). 공유를 내리면 더는 풀리지 않습니다.
- 수용 기준: 게시한 공유가 기기 ID로 풀립니다. 다른 기기가 같은 공유 ID를 게시하면 409입니다. 게시를 지우면 404입니다. `/s/{share_id}`와 `/ash/`가 HTML을 냅니다(`deprecated`, FR-H12로 옮김). (2026-11-13 D23으로 뺀 기준: 통행권과 홈 릴레이 URL로 풀림, 통행권으로 릴레이 입장. #129에서 시험과 함께 지움.) 브라우저 ash가 기기의 전용 매니저에 붙는 것은 Q19로 정한 길의 연동 시험으로 확인합니다.
- 테스트(`darkpyonix/hub/worker/test/shares.test.ts`): `test_fr_h4_share_resolves_to_hosting_device`, `test_fr_h4_share_ids_belong_to_one_device`, `test_fr_h4_unpublished_share_no_longer_resolves`, `test_fr_h4_viewer_pages_are_served`

### FR-H5 HTTPS 이름 — `Agreed`
메인 서버가 `https://<name>.darkpyonix.dev` 주소와 공인 인증서를 얻게 합니다(모바일 웹뷰의 보안 컨텍스트 요건, ember FR-N4).
- 방식 비교:
  - (A) **ACME DNS-01을 허브가 대신 게시.** 메인 서버가 자기 개인 키로 인증서를 받고, 허브는 `_acme-challenge.<name>.darkpyonix.dev` TXT만 게시합니다. TLS가 메인 서버에서 끝나므로 허브는 평문을 보지 않습니다(NFR-H1 유지). 대신 공인 IP가 없는 기기에 브라우저가 직접 닿지 못하므로, ember 앱이 루프백 포워더(127.0.0.1 → 기기 사이 전송, Ember FR-N5)로 그 이름을 열어야 합니다. (2026-11-13 INTENT D23: 메인 서버는 이제 모든 기기에서 닿아야 하므로(Ember D36) 그 이름으로 브라우저가 직접 닿게 하는 것이 Q19의 후보 (A)입니다. 그러려면 허브가 이름의 A/AAAA도 게시해야 하고, 그것은 Q19 결정 뒤에 정합니다.)
  - (B) **허브가 TLS를 끝내는 HTTPS 엣지.** 아무 브라우저나 닿지만 허브가 평문을 봅니다. NFR-H1을 깨므로 쓰지 않습니다.
  - (C) **SNI 패스스루 엣지.** 허브가 ClientHello의 SNI만 읽고 TLS 바이트를 그대로 iroh로 기기에 넘깁니다. 앱 없는 브라우저에서도 닿지만 공개 트래픽 대역폭이 허브에 걸리고, Workers로는 할 수 없어(TCP 패스스루) 별도 호스트나 Spectrum이 필요합니다. 허브는 그런 호스트를 운영하지 않으므로(INTENT D23) 이 방식은 쓰지 않습니다.
- 결정: (A)를 씁니다. (C)는 앱 없는 브라우저 접근이 필요해지면 따로 다룹니다. (B)는 쓰지 않습니다. 허브는 이름을 메인 서버 기기에 예약하고(`PUT /names/{name}`), 그 기기가 요청한 TXT 값을 **Cloudflare DNS API**로 게시합니다(`PUT /names/{name}/acme-challenge`). 기존 값 삭제와 새 값 생성은 `POST /zones/{zone_id}/dns_records/batch` 한 번이라 원자적이고, TTL은 60초입니다. API 토큰은 darkpyonix.dev 존 하나의 `Zone → DNS → Edit`만 가집니다. DNS 공급자는 `DnsProvider` 인터페이스 뒤에 있습니다. 이름을 놓거나 기기를 지우면 그 TXT도 지웁니다. 메인 서버를 바꾸면(FR-H1) 옛 메인 서버의 이름은 지우지 않고 새 메인 서버로 옮겨 가며, TXT만 지웁니다(사용자의 주소가 기계를 바꿔도 그대로 통하도록). 예약어(`www`, `api`, `relay`, `ash`, `hub`, `dns`, `ns1`, `ns2`, `mail`, `admin`, `docs`, `status`, `auth`, `link`, `qad`)는 받지 않습니다.
- 수용 기준: 메인 서버가 이름을 예약하면 201, 같은 기기가 다시 하면 200, 다른 기기는 409, `computer`는 403, 형식이 틀리거나 예약어면 400입니다. TXT 값 1~4개(각 43자 base64url)를 게시하고 지울 수 있고, 다른 값은 400, 공급자가 거절하면 502입니다. 메인 서버를 바꾸면 이름 목록의 그 이름이 새 메인 서버를 가리키고, 새 메인 서버는 그 이름의 TXT를 게시하며 옛 메인 서버는 401입니다. Cloudflare 클라이언트는 기존 레코드를 조회한 뒤 삭제와 생성을 한 batch로 보냅니다. 실제 존에서 Let's Encrypt 스테이징 인증서를 받는 것은 배포 후 확인합니다.
- 테스트(`darkpyonix/hub/worker/test/names.test.ts`): `test_fr_h5_name_reservation_and_acme_txt`, `test_fr_h5_only_main_servers_hold_names_and_names_are_unique`, `test_fr_h5_bad_values_and_provider_failures`, `test_fr_h5_release_and_device_removal_clear_records`, `test_fr_h5_names_follow_the_main_server_on_replacement`, `test_fr_h5_cloudflare_replaces_txt_in_one_batch`, `test_fr_h5_cloudflare_clear_and_errors`

### FR-H6 GitHub 로그인 — `Agreed`
허브 계정은 GitHub 로그인으로 만듭니다(사용자 결정, 2026-10-03: "OpenAI 로그인은 엠버 서버에서 사용자가 자체적으로 하는걸로 하고 허브는 깃허브 로그인으로 하자."). 계정의 정체는 GitHub 사용자의 숫자 ID(바뀌지 않고 재사용되지 않음)이고, 로그인 이름은 표시용으로만 저장합니다.
- 흐름: GitHub OAuth App, 인가 코드 + PKCE(S256) + state. `GET /auth/login`이 무작위 `state`와 PKCE 검증자를 D1에 10분짜리 일회용 거래로 남기고, `state`를 `__Host-dp_oauth` 쿠키에도 묶은 뒤 `https://github.com/login/oauth/authorize`로 보냅니다. 범위(scope)는 요청하지 않습니다(공개 프로필만 읽음). `GET /auth/callback`은 쿠키의 `state`와 같고 아직 쓰지 않은 거래인지 확인하고, 코드를 검증자와 함께 `https://github.com/login/oauth/access_token`에서 바꾸고, `GET https://api.github.com/user`로 `id`와 `login`을 읽은 뒤 그 GitHub 토큰을 폐기합니다. 그 GitHub ID의 계정을 찾거나 만들고, 30일짜리 세션 쿠키(`__Host-dp_session`, HttpOnly, Secure, SameSite=Lax)를 줍니다. `return_to`는 같은 출처의 경로만 받습니다.
- **개정(2026-10-03 제안, 2026-10-05 승인, D15 개정·FR-H13).** 로그인과 콜백은 `https://api.darkpyonix.dev/auth/login`, `/auth/callback`이고, GitHub OAuth App의 콜백 URL도 그 주소로 바꿉니다. 두 쿠키(`__Host-dp_oauth`, `__Host-dp_session`)는 API 호스트 전용입니다. `return_to`는 **프런트(`FRONT_URL`)의 경로**만 받고, 콜백은 `https://darkpyonix.dev<return_to>`로 보냅니다(그 밖은 `https://darkpyonix.dev/`). 로그아웃(`POST /auth/logout`)은 프런트가 CORS로 부릅니다.
- 운영자 선택 사항: `GITHUB_ALLOWED_IDS`(쉼표로 구분한 GitHub 사용자 ID)를 두면 그 사람들만 새 계정을 만들 수 있습니다(비우면 누구나).
- OpenAI / Sign in with ChatGPT는 허브에 넣지 않습니다. 사용자의 ChatGPT 플랜 사용은 사용자가 직접 띄운 ember server가 맡습니다(PROJECT Q2).
- 수용 기준: 로그인 시작이 `client_id`, 콜백 URL, `state`, S256 `code_challenge`를 담아 GitHub로 보내고 같은 `state`를 쿠키로 둡니다. 같은 GitHub ID로 두 번 로그인하면 같은 계정이고 로그인 이름만 갱신되며, 다른 ID는 다른 계정입니다. GitHub 토큰은 폐기되고 저장되지 않습니다. 다른 브라우저의 `state`, 다시 쓴 `state`, 틀린 PKCE 검증자는 400입니다. 허용 목록 밖의 새 사용자는 403입니다. 밖으로 나가는 `return_to`는 `/`가 됩니다. 로그아웃 뒤 세션은 401입니다. 다른 출처의 쿠키 쓰기는 403입니다. 실제 GitHub OAuth App으로 로그인되는 것은 배포 후 확인합니다.
- 테스트(`darkpyonix/hub/worker/test/github.test.ts`, 가짜 GitHub): `test_fr_h6_login_redirects_to_github_with_pkce_and_state`, `test_fr_h6_callback_creates_one_account_per_github_user`, `test_fr_h6_github_token_is_revoked_and_not_stored`, `test_fr_h6_callback_rejects_state_from_another_browser`, `test_fr_h6_state_is_single_use`, `test_fr_h6_wrong_pkce_verifier_is_refused_by_the_provider`, `test_fr_h6_allowlist_limits_new_accounts`, `test_fr_h6_return_to_stays_on_this_origin`, `test_fr_h6_logout_ends_the_session`, `test_fr_h6_session_writes_need_our_origin`

### FR-H7 Flathub 앱 검증 — `Agreed`
Flathub의 앱 ID `dev.darkpyonix.Ember`는 도메인 darkpyonix.dev로 검증합니다. Flathub가 주는 토큰을 `https://darkpyonix.dev/.well-known/org.flathub.VerifiedApps.txt`에 평문으로 둡니다. 내용은 Worker 변수 또는 비밀값 `FLATHUB_VERIFICATION_TOKEN`에서 오므로 저장소에 토큰을 넣지 않습니다. 비어 있거나 없으면 404입니다.
- **개정(2026-10-03 제안, 2026-10-05 승인, D15 개정).** Flathub는 도메인 `darkpyonix.dev` 자체를 보므로 이 파일은 apex에 있어야 하고, apex는 조직 GitHub Pages 사이트(메인 페이지)입니다. 그래서 이 파일은 darkpyonix-ash의 빌드 결과에 들어가 Pages가 정적 파일로 냅니다(FR-H12). 점으로 시작하는 경로이므로 빌드 결과에 `.nojekyll`이 있어야 합니다. 내용은 ash CI가 저장소 변수 `FLATHUB_VERIFICATION_TOKEN`에서 넣습니다. 이 값은 공개되는 파일의 내용이라 비밀은 아니지만, 소스에 박지 않고 변수로 둬서 다시 발급할 때 빌드만 다시 돌립니다. 변수가 비면 파일을 만들지 않습니다(404). API Worker의 같은 연산과 `flathub.test.ts`는 계약과 Worker에서 빼고, 수용 기준은 FR-H12의 배포 점검으로 옮깁니다.
- 수용 기준: 토큰이 있으면 200 `text/plain`이고 본문은 앞뒤 공백을 뺀 토큰입니다. 없거나 공백뿐이면 404입니다. 실제 Flathub 검증은 배포 후 확인합니다.
- 테스트(`darkpyonix/hub/worker/test/flathub.test.ts`): `test_fr_h7_verified_apps_file_serves_the_configured_token`, `test_fr_h7_verified_apps_file_is_absent_without_a_token`

### FR-H8 허브 설정 발견 — `Done` (구현됨 #21, 수용 기준 전부를 Worker 시험이 확인: 로컬 `npm test` 118건 통과 2026-11-13. 2026-11-13 D23 개정의 `relay_urls: []`는 #129의 `test_fr_h3_config_advertises_no_relay`가 확인)
**개정(2026-11-13, INTENT D23).** 허브는 릴레이를 운영하지 않으므로 `relay_urls`는 언제나 빈 목록입니다. 필드는 지우지 않고(INTENT D16) OpenAPI에 `deprecated`로 표시합니다. 기기의 릴레이 주소는 허브가 아니라 메인 서버의 주소 레코드에서 읽습니다(Ember FR-N2). Ember의 `HubConfig::discover`는 빈 목록이면 자기 설정을 그대로 둡니다. 수용 기준 "값이 `RELAY_URL`을 따름"은 "`relay_urls`가 `[]`"로 바뀌고, Worker 변수 `RELAY_URL`은 지웁니다(#129, `test_fr_h3_config_advertises_no_relay`).
클라이언트(ember, ash)가 릴레이 주소나 pkarr URL을 코드에 박아 두지 않도록, 허브가 자기 설정을 공개합니다(Ember FR-N2 연동 중 보고, 2026-10-03).
- `GET /config`(인증 없음, `Cache-Control: public, max-age=300`)는 `{hub_version, relay_urls, pkarr_url, link_url}`를 냅니다. 판 번호(`api_version`)는 두지 않습니다(INTENT D16). `hub_version`은 배포된 빌드를 알리는 정보용 문자열이고 클라이언트는 이 값으로 분기하지 않습니다. `relay_urls`는 옛 릴레이 목록 필드로 언제나 `[]`입니다(FR-H3), `pkarr_url`은 iroh `PkarrPublisher`/`PkarrResolver`에 줄 기준 URL(`<PUBLIC_URL>/pkarr`, 조회할 때는 `?token=<조회 토큰>`을 붙임, NFR-H2), `link_url`은 기기 링크 승인 페이지입니다.
- 수용 기준: 인증 없이 200이고, 값이 Worker 변수(`API_URL`, `FRONT_URL`)를 따르고 `relay_urls`는 `[]`입니다(FR-H3). 응답에 `api_version`이 없습니다. `pkarr_watch`는 `{"max_keys": 32, "max_wait": 25}`입니다.
- 테스트(`darkpyonix/hub/worker/test/config.test.ts`): `test_fr_h8_config_names_relays_and_pkarr_url`, `test_fr_h8_config_follows_the_worker_vars`, `test_fr_h8_config_advertises_pkarr_watch`
- **개정(2026-11-13, #132).** `pkarr_watch: {max_keys, max_wait}`를 더합니다(FR-H2의 감시, `max_wait`는 초로 `wait` 매개변수와 같은 단위). 클라이언트는 이 필드가 있는지로 감시를 씁니다. API는 자라기만 하므로(D16) 한 번 더한 필드는 남습니다.
- **개정(2026-10-03 제안, 2026-10-05 승인, D15 개정).** `GET https://api.darkpyonix.dev/config`에 `api_url`(`https://api.darkpyonix.dev`)과 `front_url`(`https://darkpyonix.dev`)을 더합니다. `pkarr_url`은 `<API_URL>/pkarr`, `link_url`은 `<FRONT_URL>/link`입니다. Worker 변수 `PUBLIC_URL`은 `API_URL`과 `FRONT_URL` 둘로 나눕니다. 필드 추가라 기존 필드는 그대로입니다(판 번호는 두지 않습니다, INTENT D16). 메인 페이지 빌드에는 API 주소(`https://api.darkpyonix.dev`) 하나만 넣고, 릴레이·pkarr 주소는 실행 중에 이 응답에서 읽습니다. 그래서 주소가 바뀌어도 메인 페이지를 다시 배포하지 않습니다.

### FR-H9 기기 목록 변경 알림 — `Done` [provisional] (구현됨 #21, 수용 기준 전부를 Worker 시험이 확인: 로컬 `npm test` 118건 통과 2026-11-13)
Ember는 기기 목록을 60초마다 다시 읽었고, 그래서 "지운 기기는 하트비트 한 번 안에 끊긴다"(ember FR-N3)를 맞출 수 없었습니다(Ember FR-N2 연동 중 보고, 2026-10-03). 허브가 목록이 바뀐 것을 알려 줍니다.
- **판(version)과 ETag.** 계정마다 기기 목록의 판 번호를 두고, 목록에 보이는 것이 바뀔 때마다 하나 올립니다: 기기 추가·되살림(FR-H11), 삭제, 이름·앱 정보 변경, `online` 변화. `last_seen`만 바뀌는 것(주소 게시. 2026-11-13까지는 릴레이 입장도)은 판을 올리지 않습니다. 단 주소 게시로 `online`이 바뀌면(FR-H1 개정, #129) 판을 올립니다(5분마다 오는 게시가 모든 대기자를 깨우지 않도록). `GET /devices`는 `ETag: W/"v<판>"`을 붙입니다(약한 ETag: `last_seen`은 판에 들지 않음).
- **조건부 요청.** `If-None-Match`가 지금 ETag와 같으면 304(본문 없음)입니다.
- **롱 폴링.** `?wait=<초>`(0~25)를 함께 주면, ETag가 같을 때 바로 304를 내지 않고 판이 바뀌거나 `wait`초가 지날 때까지 기다립니다. 바뀌면 200과 새 목록·새 ETag, 시간이 다 되면 304입니다. Worker는 기다리는 동안 2초마다 그 계정의 판 한 행만 읽습니다. 그래서 변경은 최대 약 2초 뒤에 전해지고, 대기 중인 클라이언트 하나는 25초에 D1 읽기 14번 정도(하루 약 4만8천 번)를 씁니다. 판이 바뀐 뒤에는 자격 증명을 다시 확인하므로, 기다리던 기기 자신이 지워졌으면 401 `device_removed`가 옵니다. 25초 상한은 프록시·모바일 망이 유휴 연결을 끊는 시간보다 짧게 둔 값입니다.
- **SSE가 아니라 롱 폴링인 이유.** Durable Object 없이 Worker는 다른 요청이 한 쓰기를 밀어 받을 수 없으므로, SSE로 해도 연결 안에서 똑같이 D1을 주기적으로 읽어야 합니다. 그러면 SSE는 연결을 더 오래 잡고(Worker 동시 연결, 모바일 배터리), 중간 프록시의 버퍼링 문제가 생기며, 다시 붙을 때의 상태 맞추기를 따로 정해야 합니다. 롱 폴링+ETag는 보통 HTTP 클라이언트로 되고, 끊겨도 마지막 ETag로 이어서 묻기만 하면 되며, `wait` 없이 쓰면 값싼 조건부 폴링이 됩니다. 계약은 그대로 두고 나중에 Durable Object로 대기자를 즉시 깨우게 바꿀 수 있습니다. 실제 부하와 Ember 사용으로 확정할 때까지 `[provisional]`입니다.
- 수용 기준: 응답에 ETag가 있고, 같은 ETag의 `If-None-Match`는 304, 다른 ETag는 바로 200입니다. 기다리는 중에 기기를 지우거나 이름을 바꾸면 200과 새 ETag가 오고, 아무 일 없으면 `wait` 뒤 304입니다. 기다리던 기기가 지워지면 401 `device_removed`입니다. 주소 게시는 ETag를 바꾸지 않고, `online` 변화는 바꿉니다. `wait`가 범위 밖이면 400입니다.
- 테스트(`darkpyonix/hub/worker/test/notify.test.ts`): `test_fr_h9_device_list_has_an_etag_and_answers_304`, `test_fr_h9_long_poll_wakes_on_a_change`, `test_fr_h9_long_poll_times_out_with_304`, `test_fr_h9_waiting_device_that_is_removed_gets_device_removed`, `test_fr_h9_only_visible_changes_move_the_etag`, `test_fr_h9_wait_is_validated`

### FR-H10 기기 앱 정보 — `Done` [provisional] (구현됨 #21, 수용 기준 전부를 Worker 시험이 확인: 로컬 `npm test` 118건 통과 2026-11-13)
기기 목록만으로 "어느 기기가 ember 노드이고 무슨 버전이며 무엇을 제공하는지" 알 수 있게, 기기가 자기 앱 정보를 허브에 적습니다(Ember FR-N2 연동 중 보고, 2026-10-03).
- 기기는 `PATCH /devices/{자기 endpoint_id} {"app": {...}}`로 적고 `{"app": null}`로 지웁니다. **그 기기 자신만** 적을 수 있습니다(세션이나 메인 서버가 남의 `app`을 적으면 403). 기기 목록과 조회의 `Device.app`에 그대로 나옵니다(없으면 `null`).
- 형식(엄격, 알 수 없는 필드는 400): `kind`(필수, `^[a-z][a-z0-9-]{0,31}$`, 예: `ember`), `version`(필수, `^[0-9A-Za-z][0-9A-Za-z.+-]{0,31}$`), `services`(선택, 기본 `[]`, 같은 형식의 이름 최대 16개, 중복 없음, 예: `["kernel-manager", "ash-host"]`).
- 허브는 이 값을 표시와 힌트로만 씁니다. 기기가 스스로 말한 것이라 권한 판단에 쓰지 않고, 클라이언트도 연결 상대를 고르는 힌트로만 씁니다(상대 인증은 iroh 키가 함). 형식을 좁게 둔 이유: 계정의 모든 기기에 그대로 보이는 값이므로 크기와 문자 집합을 묶어 두고, 자유 형식 필드가 필요해지면 그때 넓힙니다. Ember의 실제 사용으로 확정할 때까지 `[provisional]`입니다.
- 수용 기준: 기기가 적은 앱 정보가 같은 계정의 목록과 조회에 나오고, `null`로 지워집니다. 남이 적으면 403, 형식이 틀리거나 알 수 없는 필드면 400입니다.
- 테스트(`darkpyonix/hub/worker/test/devices.test.ts`): `test_fr_h10_device_reports_its_app`, `test_fr_h10_only_the_device_writes_its_app`, `test_fr_h10_app_is_validated`

### FR-H11 지운 키 다시 들이기 — `Done` [provisional] (구현됨 #21, 로컬 `npm test` 118건 통과 2026-11-13. **다른 계정**은 코드와 시험을 썼고 아직 돌리지 않음)
지운 키는 지운 계정에 다시 등록할 수 없으므로(FR-H1), 실수로 지운 메인 서버는 새 키(새 엔드포인트 ID)를 만들어야 하고 그 키를 아는 모든 곳을 고쳐야 합니다. 그래서 **계정 주인만** 지운 키를 다시 들일 수 있게 합니다(Ember FR-N2 연동 중 보고, 2026-10-03).
- 흐름: (1) 로그인한 브라우저 세션이 `POST /devices/{endpoint_id}/readmit`로 자기 계정에서 지운 키를 15분 동안 다시 받아들이겠다고 표시합니다. (2) 그 기기가 보통의 기기 링크(FR-H1)를 시작합니다. (3) 그 링크를 이 계정에 승인하는 것도 **세션만** 할 수 있고(메인 서버 토큰은 403), 표시가 살아 있는 동안만 됩니다. 표시가 없거나 지났으면 승인은 409 `readmit_required`입니다. (4) 기기가 받으면 같은 기기 행이 되살아나고 기기 토큰과 조회 토큰은 새로 발급됩니다. 역할과 이름은 새 링크의 것이고 앱 정보는 비웁니다. `main_server`로 돌아오는 링크에는 메인 서버 하나 규칙(FR-H1)이 그대로 걸립니다. 계정에 다른 메인 서버가 있으면 `replace`로만 승인되고, 받으면 그 메인 서버가 지워지며 이름이 되살아난 기기로 옮겨 갑니다.
- **다른 계정** *[leader 승인] (darkpyonix leader, 2026-12-28)*: 키를 지운 계정이 막는 것은 자기 계정으로 돌아오는 것뿐입니다. 지운 키는 다른 계정에 들어갈 수 있고, 예전 계정의 허용은 필요 없습니다. 서버를 넘겨받은 사람이 자기 계정에 연결할 수 있어야 하고, 예전 주인이 그것을 막을 까닭이 없기 때문입니다.
  - 새 기기와 같은 두 가지를 모두 거칩니다: 그 키의 서명(FR-H1의 받기)과 새 계정의 승인(FR-H1의 권한. `main_server`는 세션만). 새 계정에는 그 키가 전에 다른 계정에 있었다는 것을 알리지 않습니다.
  - 새 계정은 예전 계정의 것을 하나도 받지 않습니다. 이름, 공유, 주소 레코드, 앱 정보, 만든 때, 토큰이 모두 새것입니다. 예전 기기 토큰과 조회 토큰은 401이고, 기다리던 `GET /pkarr/watch`도 401로 끝납니다.
  - 한 키는 언제나 계정 하나에만 살아 있습니다. 살아 있는 키의 링크 요청은 409이고, 두 계정이 함께 승인했으면 먼저 받은 쪽만 201, 나중은 409입니다.
  - 지운 기록은 계정마다 따로 남습니다. 키가 다른 계정에 들어갔다가 거기서 지워져도, 처음 지운 계정으로 돌아가려면 그 계정이 다시 들여야 합니다. 예전 계정의 지운 기기 목록에도 그대로 나옵니다.
- 지운 기기 목록: 다시 들일 키를 고르려면 그 엔드포인트 ID를 알아야 하므로, 로그인한 세션은 `GET /removed-devices`로 자기 계정에서 지운 기기를 봅니다. 항목마다 `endpoint_id`, 지울 때의 `name`과 `role`, `created_at`, `removed_at`, 그리고 다시 들이기 표시가 살아 있으면 그 만료(`readmit_until`, 아니면 `null`)가 나옵니다. 최근에 지운 것부터 100개까지입니다. 다시 들여 받은 기기는 이 목록에서 빠지고 기기 목록(`GET /devices`)에 나옵니다. 기기 토큰(메인 서버 것도)은 403입니다. 다시 들이기 자체가 세션만의 일이므로 목록도 세션에만 보입니다. 지운 기기의 이름과 역할은 계정 바깥에 드러나지 않습니다.
- 지울 때 이미 없어진 것(이름, 공유, 주소 레코드, 옛 토큰)은 돌아오지 않습니다. 옛 기기 토큰은 그 뒤 `invalid_credentials`입니다.
- 설계 이유: 키가 새서 지운 경우를 생각하면 키 소유 증명만으로 지운 계정에 돌아오게 할 수 없습니다. 그래서 두 번의 사람 확인(표시와 승인)을 세션에만 맡기고, 표시는 짧게(링크 수명과 같은 15분) 둡니다. 메인 서버 토큰을 빼는 이유는 FR-H1의 `main_server` 승인 제한과 같습니다(새어 나간 메인 서버 토큰으로 지운 기기를 되살리지 못하게). Ember의 실제 사용으로 확정할 때까지 `[provisional]`입니다.
- 수용 기준: 지운 키의 링크를 지운 계정의 세션이 승인하면 409 `readmit_required`, 다시 들이기를 표시한 뒤에는 204입니다. 메인 서버 토큰의 표시와 승인은 403입니다. 받은 뒤 기기가 목록에 다시 나오고 새 토큰이 통하며 옛 토큰은 401 `invalid_credentials`입니다. 15분이 지나면 승인은 다시 409입니다. 다른 계정의 세션이 승인하면 표시 없이 204이고, 받은 기기는 새 계정의 목록에만 나오며, 예전 계정의 이름·공유·주소 레코드·만든 때가 따라오지 않고, 예전 두 토큰은 401입니다. 그 뒤 새 계정이 지워도 처음 계정의 승인은 여전히 409 `readmit_required`입니다. 두 계정이 승인한 링크 둘 중 나중에 받는 것은 409입니다. 지우지 않은 기기의 표시는 409, 다른 계정의 기기는 404입니다. 다른 메인 서버가 있을 때 `main_server`로 돌아오는 링크의 승인은 `replace` 없이 409 `main_server_exists`이고, `replace`로 승인해 받으면 되살아난 기기가 유일한 메인 서버가 되고 바뀐 메인 서버의 토큰은 401 `device_removed`이며 이름이 옮겨 갑니다. 지운 기기 목록은 세션에 지운 기기를 최근 것부터 지울 때의 이름·역할·`removed_at`과 함께 보여 주고, 다시 들이기를 표시하면 `readmit_until`이 나오며, 되살아난 기기와 다른 계정의 기기는 나오지 않습니다. 기기 토큰은 403입니다.
- 테스트(`darkpyonix/hub/worker/test/devices.test.ts`): `test_fr_h11_owner_readmits_a_removed_key`, `test_fr_h11_readmission_expires`, `test_fr_h11_readmit_needs_a_removed_device_of_the_account`, `test_fr_h11_owner_lists_removed_devices`, `test_fr_h11_only_a_session_lists_removed_devices`, `test_fr_h11_a_readmitted_main_server_must_replace_the_current_one`, `test_fr_h11_a_removed_key_joins_another_account_with_nothing_of_the_old_one`, `test_fr_h11_a_key_that_moved_on_still_needs_its_old_accounts_leave_to_return`, `test_fr_h11_a_key_is_live_in_one_account_only`, `test_fr_h11_a_watch_ends_when_its_key_moves_to_another_account`

### FR-H12 호스트 역할 분담과 루트 메인 페이지 — `Agreed`
INTENT D15 개정의 사용자 결정(2026-10-03): "동적 기능은 서브 도메인으로 해놓고, 루트 darkpyonix.dev가 그걸 띄우도록", "darkpyonix.dev/는 메인 페이지고 darkpyonix.dev/dioxus-compose는 가이드인거잖아", 프런트 저장소는 "darkpyonix-ash". 호스트는 §10 머리의 표대로 나눕니다.
- **루트(`darkpyonix.dev/`)는 정적 메인 페이지입니다.** darkpyonix-ash 웹 빌드(랜딩 + ash 웹 앱)를 조직 GitHub Pages 사이트 `DarkPyonix/DarkPyonix.github.io`(`main`의 루트, custom domain `darkpyonix.dev`, HTTPS 강제)로 냅니다. 서버 코드, 쿠키, 비밀값이 없고, 동적인 일은 모두 `api.darkpyonix.dev`를 부릅니다(2026-11-13 D23: `relay.darkpyonix.dev`는 없음. 공유한 커널에 닿는 길은 Q19). apex의 DNS(GitHub Pages A/AAAA, DNS only)와 `www`는 지금 그대로입니다.
- **빌드와 배포는 darkpyonix-ash가 합니다.** ash CI가 웹 빌드를 만들고, `DarkPyonix.github.io`에만 쓰기 권한이 있는 배포 키(ash 저장소 비밀값 `PAGES_DEPLOY_KEY`)로 빌드 결과 전체를 그 저장소 `main`에 새 커밋으로 올립니다(강제 푸시 없음, 이력이 곧 배포 기록). 조직 사이트 저장소에는 워크플로가 없습니다. 이 저장소(darkpyonix)는 메인 페이지가 지켜야 할 경로·파일 계약과 API만 가집니다. 빌드 결과의 최상위는 다음과 같습니다.
  - `index.html`(앱 HTML), `404.html`(`index.html`과 같은 내용), `link.html`·`new.html`(같은 내용. Pages는 `/link`를 `link.html`로 리디렉트 없이 내므로 `?code=`가 그대로 남음), `assets/`(해시 붙은 JS·CSS, 모든 참조는 `/assets/…` 절대 경로), `CNAME`(`darkpyonix.dev`), `.nojekyll`(Jekyll 처리를 끄고 점으로 시작하는 경로를 내게 함), `sandbox/index.html`(NFR-H3의 렌더러 페이지, 자기 meta CSP를 가짐), `.well-known/org.flathub.VerifiedApps.txt`(FR-H7), `robots.txt`, 그리고 교차 출처 격리를 쓸 때 서비스 워커 파일(아래).
  - Pyodide와 그 패키지는 빌드에 넣지 않고 CDN(jsDelivr)에서 받습니다. GitHub Pages의 사이트 크기(1 GB)와 대역폭(월 100 GB, 권고) 한도 안에 머물기 위해서입니다.
- **경로와 상태 코드.** `/`(랜딩, 로그인했으면 내 노트북), `/link`(기기 승인, FR-H1), `/new`(노트북 올리기)는 실제 파일이라 200입니다. `/n/<notebook_id>`, `/n/<notebook_id>/v/<version>`(FR-H16, FR-H17), `/s/<share_id>`(FR-H4, 토큰은 `#` 뒤)는 파일이 없으므로 Pages가 `404.html`을 냅니다. 내용은 같은 앱이라 그대로 뜨고, 앱은 `location.pathname`으로 경로를 고릅니다(다른 주소로 리디렉트하지 않으므로 `#` 뒤 토큰이 그대로 남음). HTTP 상태는 404이므로 검색 엔진과 링크 미리보기는 이 페이지를 쓰지 못합니다(FR-H15). 없는 노트북이나 공유는 앱이 API 응답을 보고 화면에 표시합니다.
- **가이드와 경로 나눠 쓰기.** 프로젝트 가이드는 각 저장소의 GitHub Pages 프로젝트 사이트로 `darkpyonix.dev/<저장소>/`에 그대로 있습니다(예: `/dioxus-compose/`). Pages는 프로젝트 사이트가 있는 저장소 이름의 경로를 그 사이트로 먼저 보내므로 두 규칙을 지킵니다. (1) 메인 페이지는 Pages가 켜진 저장소의 이름을 최상위 경로로 쓰지 않습니다. (2) 조직은 메인 페이지의 최상위 이름(`n`, `s`, `link`, `new`, `assets`, `sandbox`, `.well-known`)과 같은 이름의 저장소에 Pages를 켜지 않습니다. ash CI는 배포 전에 조직의 Pages 사이트 목록과 빌드 결과의 최상위 이름이 겹치지 않는지 확인합니다.
- **헤더를 정할 수 없는 것의 처리.** GitHub Pages는 응답 헤더를 바꿀 수 없습니다.
  - CSP는 앱 HTML의 `<meta http-equiv="Content-Security-Policy">`로 둡니다: `default-src 'self'`, `script-src 'self'`와 ash 런타임이 받는 CDN, `connect-src 'self' https://api.darkpyonix.dev`와 그 CDN, 그리고 Q19로 정한 전용 매니저의 주소(2026-11-13 D23로 `relay.darkpyonix.dev`를 뺌), `frame-src 'self'`(NFR-H3의 렌더러 페이지. 사용자 콘텐츠 도메인을 쓰기로 하면 그 도메인), `base-uri 'none'`, `form-action 'none'`. `frame-ancestors`는 meta로 쓸 수 없어서 빠집니다. `Referrer-Policy`는 `<meta name="referrer" content="no-referrer">`입니다.
  - **클릭재킹**(`/link` 승인을 남의 사이트에 끼워 누르게 하기)은 두 겹으로 막습니다. API 세션 쿠키가 `SameSite=Lax`라(FR-H13) 남의 사이트 안에 끼워진 메인 페이지가 보내는 API 요청에는 쿠키가 실리지 않고, 그래서 승인은 401입니다. 그리고 앱은 `window.top !== window.self`이면 화면을 그리지 않습니다. 앱 전체가 스크립트로 그려지므로 스크립트를 끈 iframe에서는 아무것도 보이지 않습니다.
  - **교차 출처 격리(COOP/COEP, `SharedArrayBuffer`).** 호스팅한 노트북 보기(FR-H16)와 라이브 커널로 열기(FR-H17)는 브라우저에서 Python을 돌리지 않으므로 필요 없습니다. ash의 브라우저 내 Python(Pyodide)은 격리가 있으면 Web Worker에서(화면이 멈추지 않고 인터럽트 가능), 없으면 메인 스레드에서 돕니다. 격리가 필요한 화면은 ash가 이미 가진 서비스 워커(응답에 COOP/COEP를 덧붙임, `starboard-sw.js`)로 켭니다 [provisional]. 이 방식은 첫 방문 때 한 번 다시 읽어야 하고, 그 화면이 받는 교차 출처 자원은 CORS나 `Cross-Origin-Resource-Policy`가 있어야 합니다(API는 CORS, jsDelivr는 CORS `*`). 격리는 최상위 문서의 성질이라 iframe만 다른 호스트에서 띄워서는 얻을 수 없습니다.
- **API 호스트는 HTML을 내지 않습니다.** `api.darkpyonix.dev`가 내는 HTML은 없고, `/auth/*`는 리디렉트만 합니다. 반대로 `https://darkpyonix.dev/me` 같은 API 경로는 API가 아니라 메인 페이지의 404 응답입니다.
- 수용 기준(배포 후 점검 스크립트, ash CI의 배포 뒤 단계): `https://darkpyonix.dev/`, `/link?code=BCDF-GHJK`, `/new`가 200 `text/html`, `/n/n_<32 hex>`와 `/s/s_<16 hex>`가 404 `text/html`이고 본문이 `index.html`과 같으며, 모든 앱 HTML에 위 meta CSP와 referrer가 있습니다. `/dioxus-compose/`가 그 저장소의 가이드를 냅니다(메인 페이지가 가로채지 않음). `/.well-known/org.flathub.VerifiedApps.txt`는 200 `text/plain`입니다(FR-H7). 응답에 `Set-Cookie`가 없습니다. 메인 페이지를 다른 출처의 iframe에 넣으면 아무것도 그려지지 않고, 그 안에서 `/link` 승인을 보내도 401입니다. `https://api.darkpyonix.dev/config`는 200 JSON입니다.
- 테스트(darkpyonix-ash): `test_fr_h12_front_routes_serve_the_app`, `test_fr_h12_guides_stay_on_project_sites`, `test_fr_h12_build_names_do_not_collide_with_pages_repos`, `test_fr_h12_front_sets_no_cookies`, `test_fr_h12_framed_front_renders_nothing_and_cannot_approve`

### FR-H13 브라우저에서 API 부르기(CORS, 쿠키, OAuth) — `Done` (구현됨 #21, 수용 기준 전부를 Worker 시험이 확인: 로컬 `npm test` 118건 통과 2026-11-13)
프런트와 API가 다른 호스트이므로 브라우저 경로를 정합니다.
- **CORS.** 허용 출처는 정확히 `FRONT_URL`(`https://darkpyonix.dev`) 하나이고, 운영자가 `CORS_DEV_ORIGINS`(쉼표 구분, 예: `http://localhost:5173`)를 두면 그것도 더합니다 [provisional]. 허용 출처의 요청에는 `Access-Control-Allow-Origin: <그 출처>`, `Access-Control-Allow-Credentials: true`, `Vary: Origin`, `Access-Control-Expose-Headers: ETag`를 붙입니다. 사전 요청(`OPTIONS`)은 204와 `Access-Control-Allow-Methods: GET, POST, PUT, PATCH, DELETE`, `Access-Control-Allow-Headers: Authorization, Content-Type, If-None-Match`, `Access-Control-Max-Age: 600`입니다. 그 밖의 출처(사용자 이름 서브도메인 `<name>.darkpyonix.dev`, 출처 `null` 포함)에는 CORS 헤더를 붙이지 않습니다. 기기 토큰을 쓰는 기기(ember, CLI)는 브라우저가 아니라 CORS와 무관합니다.
- **쿠키.** `__Host-dp_session`과 `__Host-dp_oauth`는 `api.darkpyonix.dev`가 `Domain` 없이(`__Host-` 접두어 규칙) `Path=/; Secure; HttpOnly; SameSite=Lax`로 둡니다. 프런트는 쿠키를 읽지 못하고, 로그인 여부는 `GET /me`(401이면 로그아웃 상태)로 압니다. 프런트와 API는 같은 사이트(`darkpyonix.dev`)이므로 `SameSite=Lax` 쿠키가 `credentials: "include"` 요청에 실리고, 서드파티 쿠키 차단과 무관합니다.
- **쿠키 쓰기의 출처 검사.** 쿠키로 인증한 쓰기 요청은 `Origin`이 `FRONT_URL`(또는 `CORS_DEV_ORIGINS`)이 아니면 403입니다(§10 인증 모델). 같은 사이트의 사용자 이름 서브도메인은 남의 서버이므로 여기서 막힙니다.
- **OAuth.** FR-H6 개정대로 로그인은 메인 페이지가 `https://api.darkpyonix.dev/auth/login?return_to=<경로>`로 최상위 이동하는 것이고(iframe·팝업 아님), 콜백은 `https://api.darkpyonix.dev/auth/callback`이며, 끝나면 `https://darkpyonix.dev<return_to>`로 302합니다. `return_to`는 `/`로 시작하고 `//`나 `\`로 시작하지 않는 경로와 쿼리만 받습니다. **URL 조각(`#` 뒤)은 `return_to`에 넣지 않습니다.** 공유 토큰(FR-H4, FR-H17)이 API로 가면 안 되므로, 메인 페이지는 로그인으로 떠나기 전에 조각을 `sessionStorage`에 두고 돌아와서 되살립니다. 콜백 302는 GitHub OAuth와 API 쪽 리디렉트만 거치므로 상태가 메인 페이지 호스팅(Pages)과 무관합니다.
- **옛 `/link` 페이지의 예외 [leader, 2026-11-23, 오너가 바꿀 수 있음].** Worker가 아직 내는 `deprecated` 승인 페이지 `https://api.darkpyonix.dev/link?code=…`가 동작하도록 두 가지를 허용합니다. 메인 페이지의 `/link`(FR-H12)가 없는 동안 살아 있는 허브 점검(§10)이 이 페이지를 쓰기 때문입니다. (1) 쿠키로 인증한 쓰기의 출처 검사는 `POST /link-codes/{user_code}` 하나에만 API 자신의 출처(`API_URL`)도 받습니다. 다른 쿠키 쓰기에서 `API_URL` 출처는 그대로 403입니다. CORS 헤더는 바뀌지 않습니다(같은 출처 요청이라 필요 없음). (2) 로그인 콜백은 `return_to`의 경로가 정확히 `/link`이면 `FRONT_URL` 대신 `API_URL`로 302합니다. 나머지 `return_to`는 그대로 `FRONT_URL`입니다. **이 예외는 FR-H12의 `/link` 메인 페이지를 내는 PR에서 Worker의 `/link` 연산과 함께 지웁니다.**
- 수용 기준: `Origin: https://darkpyonix.dev`의 사전 요청은 204와 위 헤더, 실제 요청은 그 출처를 그대로 돌려줍니다. `Origin: https://studio.darkpyonix.dev`나 `null`에는 `Access-Control-Allow-Origin`이 없고, 그 출처의 쿠키 쓰기는 403입니다. `Origin: https://api.darkpyonix.dev`의 쿠키 쓰기는 `POST /link-codes/{user_code}`만 통하고 `POST /auth/logout`은 403입니다(위 예외). 로그인 콜백의 `Set-Cookie`에 `Domain`이 없고 이름이 `__Host-`로 시작합니다. 콜백은 `https://darkpyonix.dev/<return_to>`로 302하고(경로가 `/link`이면 위 예외대로 `https://api.darkpyonix.dev/link…`), 바깥 `return_to`(`https://…`, `//evil`, `/\evil`)는 `https://darkpyonix.dev/`가 됩니다.
- 테스트(`darkpyonix/hub/worker/test/cors.test.ts`): `test_fr_h13_cors_allows_only_the_front`, `test_fr_h13_preflight_lists_methods_and_headers`, `test_fr_h13_session_cookie_is_host_only_on_the_api`, `test_fr_h13_callback_returns_to_the_front`, `test_fr_h13_cookie_writes_from_user_subdomains_are_refused`, `test_fr_h13_deprecated_link_page_can_approve_from_the_api_origin`

### FR-H14 노트북 보관과 판 — `Done` (구현됨 #21, 수용 기준 전부를 Worker 시험이 확인: 로컬 `npm test` 118건 통과 2026-11-13)
사용자 결정(2026-10-03): 허브는 "ash 노트북 호스팅까지" 합니다. 허브는 노트북을 보관하고 보여 줄 뿐 실행하지 않습니다(INTENT D15 개정).
- **노트북.** `notebook_id`는 `n_<32 hex>`(128비트 난수)입니다. `unlisted` 링크(FR-H15)는 ID를 아는 것이 곧 권한이므로 추측할 수 없어야 합니다. 노트북은 계정 하나의 것이고 `title`(1~120자), `visibility`(FR-H15), `share_id`(FR-H17, 없으면 `null`), `latest_version`, `created_at`, `updated_at`, 만든 기기(`created_by`: 세션이면 `null`)를 가집니다.
- **판(version).** 판은 바꿀 수 없는 스냅숏이고 노트북마다 1부터 하나씩 올라갑니다(지운 번호는 다시 쓰지 않음). 판 하나는
  - `source`(필수): 노트북 파일 하나(FORMAT의 `.py` 또는 `.pynb`) 그대로. 파일 이름은 `^[^/\\\x00]{1,128}\.(py|pynb)$`이고, 본문은 UTF-8이며 NUL이 없어야 합니다. 허브는 FORMAT §2.2의 셀 표식으로 셀 수만 세어 둡니다(검사용, 실행하지 않음).
  - `run`(선택): 그 파일의 실행 기록 하나(`__runs__/<파일 이름>/<session_id>.ipynb`). JSON 객체이고 `nbformat`이 4, `cells`가 배열, 출력의 `output_type`이 `stream`·`display_data`·`execute_result`·`error` 중 하나여야 합니다. 파일 이름의 ID(세션 기록의 `session_id`)를 `run_id` 필드로 함께 저장합니다. 실행 기록과 소스가 맞는지는 검사하지 않습니다. 보여 줄 때 FR-R4 맵핑 규칙이 소스가 다른 셀을 `stale`로 표시합니다. FR-R5의 사이드카 로그(`.cell<n>.log`)는 올리지 않습니다.
  - `message`(선택, 0~500자)와 각 부분의 `sha256`, 크기, `created_at`, 올린 주체.
- **올리기.** `POST /notebooks`로 노트북을 만들고, `POST /notebooks/{notebook_id}/versions`(`multipart/form-data`, 부분 `source`·`run`·`message`)로 판을 더합니다. 새 판 번호는 D1 한 문장(`UPDATE notebooks SET latest_version = latest_version + 1 WHERE … RETURNING`)으로 정하므로 동시에 올려도 번호가 겹치지 않습니다. 본문을 R2에 먼저 쓰고 D1에 행을 넣습니다. D1이 실패해 남은 R2 객체는 Cron이 지웁니다.
- **누가.** 만들기와 판 올리기: 로그인 세션, 또는 그 계정의 `main_server`·`computer` 기기 토큰(공유 게시와 같은 범위, `client`는 403). 제목·공개 범위·`share_id` 바꾸기와 지우기: 계정 권한(세션 또는 `main_server`) 또는 그 노트북을 만든 기기 [provisional]. 다른 계정에서는 비공개 노트북이 없는 것과 같습니다(404).
- **저장소.** 목록·권한·판 메타데이터는 D1(`notebooks`, `notebook_versions`), 본문은 비공개 R2 버킷(`darkpyonix-notebooks`, 키 `nb/<account_id>/<notebook_id>/<version>/source|run`)입니다. D1의 행·값 상한(약 2 MB)과 DB 크기 상한 때문에 본문을 D1에 두지 않습니다. 본문은 Worker를 거쳐서만 나갑니다(R2 공개 버킷 없음).
- **읽기.** `GET /notebooks/{notebook_id}`(메타데이터와 판 목록), `GET /notebooks/{notebook_id}/versions/{version}`(판 메타데이터), `…/source`, `…/run`(본문). `{version}`에는 `latest`를 쓸 수 있습니다. 본문 응답은 `source`가 `text/plain; charset=utf-8`, `run`이 `application/json`이고, `X-Content-Type-Options: nosniff`, `Content-Security-Policy: sandbox; default-src 'none'`, `Content-Disposition: attachment; filename=…`, `ETag: "<sha256>"`를 붙입니다. 그래서 주소창으로 열어도 문서로 실행되지 않습니다(NFR-H3). 캐시는 `private, max-age=60` [provisional]: 판은 바뀌지 않지만 공개 범위는 바뀔 수 있어서 공유 캐시에 오래 두지 않습니다.
- 수용 기준: 노트북을 만들면 201과 `n_<32 hex>`, 판을 둘 올리면 1과 2, 동시에 둘 올려도 서로 다른 연속 번호입니다. 받은 `source`·`run`이 올린 바이트와 같고(`sha256`), `latest`가 가장 높은 판입니다. UTF-8이 아니거나 NUL이 있는 소스, 확장자가 틀린 이름, `nbformat`이 4가 아니거나 출력 형식이 틀린 실행 기록은 400입니다. `client` 기기 토큰은 403, 다른 계정은 404입니다. 본문 응답에 위 헤더가 있습니다.
- 테스트(`darkpyonix/hub/worker/test/notebooks.test.ts`): `test_fr_h14_create_and_push_versions`, `test_fr_h14_versions_are_numbered_once_under_concurrency`, `test_fr_h14_content_round_trips_with_sha256`, `test_fr_h14_rejects_malformed_source_and_run`, `test_fr_h14_client_devices_cannot_publish`, `test_fr_h14_other_accounts_cannot_read_or_push`, `test_fr_h14_content_responses_cannot_render_as_documents`

### FR-H15 공개 범위 — `Done` (구현됨 #21, 수용 기준 전부를 Worker 시험이 확인: 로컬 `npm test` 118건 통과 2026-11-13)
노트북의 `visibility`는 셋입니다. 기본은 가장 좁은 `private`입니다.

| 값 | 누가 읽나 | 목록에 나오나 | 검색 엔진 |
|---|---|---|---|
| `private` | 그 계정(세션, 그 계정의 기기 토큰) | 자기 목록(`GET /notebooks`)에만 | 아님 |
| `unlisted` | 링크(ID)를 아는 누구나, 인증 없이 | 자기 목록에만 | `X-Robots-Tag: noindex` |
| `public` | 누구나, 인증 없이 | 자기 목록과 `GET /users/{github_login}/notebooks` | 막지 않음. 단 메인 페이지의 `/n/<id>`는 HTTP 404 상태라(FR-H12) 실제로 색인되지 않음 [provisional] |

- 읽기 권한이 없으면 403이 아니라 404입니다(있는지도 드러내지 않음). `private`으로 바꾸면 그 순간부터 남의 API 읽기는 404입니다. 이미 받아 간 사본과 60초 캐시(FR-H14)는 회수할 수 없습니다.
- 공개 범위는 노트북 단위이고 모든 판에 같이 걸립니다. 판마다 다르게 두지 않습니다(판을 숨기려면 그 판을 지움, FR-H18).
- 수용 기준: `private` 노트북은 인증 없이 404, 같은 계정의 세션·기기 토큰으로 200입니다. `unlisted`는 인증 없이 200이고 `X-Robots-Tag: noindex`가 붙으며 사용자 공개 목록에 나오지 않습니다. `public`은 인증 없이 200이고 사용자 공개 목록에 나옵니다. `public`을 `private`으로 바꾸면 인증 없는 읽기가 바로 404입니다.
- 테스트(`darkpyonix/hub/worker/test/notebooks.test.ts`): `test_fr_h15_private_notebooks_are_hidden`, `test_fr_h15_unlisted_notebooks_open_by_link_only`, `test_fr_h15_public_notebooks_are_listed`, `test_fr_h15_going_private_takes_effect_at_once`

### FR-H16 커널 없이 읽기 전용으로 보기 — `Agreed`
프런트의 `/n/<notebook_id>`(최신 판)와 `/n/<notebook_id>/v/<version>`은 저장된 판을 **커널과 기기 없이** 보여 줍니다.
- 프런트는 API에서 판 메타데이터와 `source`·`run`을 받아, FORMAT의 규칙으로 셀을 나누고(FR-F1과 같은 결과), FR-R4의 맵핑 순서(`id` → `source_sha256` → `index`)로 실행 기록의 출력을 셀에 붙이며, 소스가 다른 셀은 `stale`로 표시합니다. 마크다운 셀(`darkpyonix.markdown`)은 마크다운으로, 출력은 nbformat MIME 우선순위대로 그립니다.
- `text/html`, `application/javascript`, `image/svg+xml`, 위젯 MIME처럼 스크립트가 돌 수 있는 출력과 마크다운 안의 HTML은 NFR-H3의 샌드박스에서만 그립니다. `text/plain`, `image/png`, `image/jpeg`, `error`, `stream`은 프런트가 텍스트·이미지로 그립니다.
- 판 고르기, 소스와 실행 기록 내려받기, "라이브로 열기"(FR-H17, 공유가 걸려 있을 때)를 둡니다.
- 수용 기준: 주인의 기기가 꺼져 있거나 닿지 못해도 `public` 노트북의 모든 셀과 출력이 그려집니다. 실행 기록 뒤에 고친 셀은 `stale`로 표시되고 출력은 남습니다. 실행 기록이 없는 판은 코드와 마크다운만 그려집니다. `text/html` 출력 안의 스크립트는 프런트의 DOM, 저장소, API 쿠키에 닿지 못합니다(NFR-H3).
- 테스트(darkpyonix-ash): `test_fr_h16_renders_stored_outputs_without_a_kernel`, `test_fr_h16_marks_stale_cells`, `test_fr_h16_cell_split_matches_the_kernel_parser`(FORMAT 예시 파일로 FR-F1 파서와 같은 셀 목록인지 확인)

### FR-H17 라이브 커널로 열기 — `Agreed` (브라우저가 기기에 닿는 부분은 `Draft`: PROJECT Q19, #130)
호스팅한 노트북을 주인의 살아 있는 커널에 붙여 엽니다. 실행은 언제나 주인의 기기에서 일어나고, 허브는 실행하지 않습니다.
- 주인은 `PATCH /notebooks/{notebook_id} {"share_id": "s_…"}`로 공유(FR-H4)를 겁니다. 그 공유는 같은 계정의 기기가 게시한 것이어야 합니다(아니면 409 `share_not_in_account`, 게시되지 않았으면 404). `{"share_id": null}`로 뗍니다. 노트북을 읽을 수 있는 사람에게 `share_id`가 보입니다. `share_id`만으로는 커널에 접근할 수 없습니다(토큰은 매니저가 검사, FR-A3).
- 링크는 `https://darkpyonix.dev/n/<notebook_id>#<공유 토큰>`입니다. 토큰은 URL 조각이라 허브로 가지 않습니다. 프런트는 조각에 토큰이 있고 노트북에 `share_id`가 있으면 `GET /shares/{share_id}`(FR-H4)로 그 공유를 연 기기를 알아내고, 그 기기의 전용 매니저에 붙습니다. 어떤 길로 붙는지는 Q19에서 정합니다(INTENT D23: 브라우저 iroh와 손님 릴레이 통행권으로 허브 릴레이를 거치던 길은 없어짐). 무엇을 할 수 있는지는 매니저가 토큰의 권한(`viewer1`~`admin`, FR-A3)으로 정합니다. 그냥 공유 링크 `https://darkpyonix.dev/s/<share_id>#<토큰>`도 그대로 씁니다.
- 라이브 화면은 호스팅한 판이 아니라 주인 기기의 파일(매니저의 `GET /kernels/{id}/document`)을 보여 줍니다. 호스팅한 판의 소스 해시와 다르면 프런트가 그 사실을 표시합니다.
- 토큰이 없거나, 공유가 내려갔거나, 기기에 닿지 못하면 프런트는 읽기 전용 보기(FR-H16)로 남고 이유를 보여 줍니다.
- 수용 기준: 같은 계정의 공유는 걸리고, 다른 계정의 공유는 409, 없는 공유는 404입니다. 노트북 메타데이터에 `share_id`가 나옵니다. 공유가 내려가면(FR-H4) 노트북의 `share_id`는 `null`이 됩니다. 브라우저에서 토큰이 있는 노트북 링크가 기기의 매니저에 붙어 실행하는 것(`viewer3`)과 토큰 없이 읽기 전용으로 남는 것은 Q19로 정한 길의 연동 시험으로 확인합니다.
- 테스트(`darkpyonix/hub/worker/test/notebooks_live.test.ts`): `test_fr_h17_attach_a_share_of_the_same_account`, `test_fr_h17_other_accounts_and_unknown_shares_are_refused`, `test_fr_h17_unpublished_share_detaches`. 연동: `test_fr_h17_notebook_link_with_token_reaches_the_live_kernel`

### FR-H18 지우기 — `Done` (구현됨 #21, #124, develop CI 실행 42333440046 통과)
- `DELETE /notebooks/{notebook_id}`는 노트북과 모든 판을 지웁니다(204). 그 뒤 모든 읽기는 404이고, R2 본문은 같은 요청에서 지우되 실패한 것은 Cron이 24시간 안에 지웁니다.
- `DELETE /notebooks/{notebook_id}/versions/{version}`은 판 하나를 지웁니다(204). 번호는 다시 쓰지 않고, `latest`는 남은 판 중 가장 높은 것을 가리킵니다. 남은 판이 없으면 `latest_version`은 `null`이고 `latest` 읽기는 404입니다.
- 권한은 FR-H14의 "지우기"와 같습니다. 기기를 지워도(FR-H1) 그 기기가 만든 노트북은 계정에 남고, 그 기기의 공유가 지워지므로 그 공유를 건 노트북의 `share_id`는 `null`이 됩니다.
- 계정 삭제는 지금 허브 연산이 없습니다. 생기면 그 계정의 노트북과 R2 본문을 모두 지우는 것을 그 요구사항의 수용 기준에 넣습니다.
- 수용 기준: 지운 노트북과 판은 주인에게도 404이고 R2에 본문이 남지 않습니다(Cron 뒤). 판을 지우면 `latest`가 내려가고, 새로 올린 판은 지운 번호 다음 번호입니다. 다른 계정이나 `client`의 삭제는 404/403입니다. 기기를 지우면 그 기기의 공유를 건 노트북의 `share_id`가 `null`이 됩니다.
- 테스트(`darkpyonix/hub/worker/test/notebooks.test.ts`): `test_fr_h18_delete_notebook_removes_every_version`, `test_fr_h18_delete_version_keeps_numbers`, `test_fr_h18_deleted_versions_are_gone_for_the_owner`, `test_fr_h18_other_accounts_and_clients_cannot_delete`, `test_fr_h18_removed_device_notebooks_stay_with_the_account`, `test_fr_h18_cron_purges_orphaned_blobs`, `notebooks_live.test.ts`의 `test_fr_h18_device_removal_detaches_shares`, `test_fr_h18_replaced_main_server_detaches_shares`

### FR-H19 크기·할당량·남용 제한 — `Done` [provisional] (구현됨 #21, develop CI 실행 42333440046 통과)
값은 모두 실제 사용을 보고 바꿀 수 있는 처음 값입니다.
- **크기.** `source` 1 MiB, `run` 16 MiB(Worker 메모리 128 MB 안에서 JSON을 검사할 수 있는 크기이고, FR-R5가 셀 하나의 스트림을 16 MiB로 자르는 것과 맞춤), 요청 전체 18 MiB. 넘으면 413입니다.
- **할당량(계정당).** 노트북 200개, 노트북당 판 100개, 저장 합계 512 MiB. 넘으면 409 `quota_exceeded`이고, 오래된 판을 저절로 지우지 않습니다.
- **빈도.** 판 올리기는 계정당 분당 10번(Workers Rate Limiting), 노트북 만들기는 계정당 분당 10번입니다. 인증 없는 노트북 읽기는 IP당 분당 300번입니다. 넘으면 429입니다.
- **신고와 내리기.** 누구나 `POST /notebooks/{notebook_id}/report {"reason": …}`로 `public`·`unlisted` 노트북을 신고할 수 있습니다(IP당 시간당 10번). 운영자는 `POST /admin/notebooks/{notebook_id}/takedown`(`OPERATOR_SECRET`)으로 노트북을 내립니다. 내린 노트북은 주인 아닌 사람에게 404이고, 주인에게는 `taken_down: true`로 보이며 공개 범위를 넓힐 수 없습니다(409). 가입 허용 목록(`GITHUB_ALLOWED_IDS`, FR-H6)은 그대로 첫 방어선입니다.
- 수용 기준: 각 크기 한계를 1바이트 넘기면 413, 할당량을 넘기면 409 `quota_exceeded`, 빈도를 넘기면 429입니다. 내린 노트북은 인증 없이 404, 주인에게 `taken_down: true`이고, 운영자 비밀이 틀리면 401입니다.
- 구현 메모: 신고의 시간당 한도는 Workers Rate Limiting의 기간(10초·60초)으로 낼 수 없어 D1 `notebook_reports`를 세어 막습니다(주소는 SHA-256만 저장). 운영자 비밀이 설정되지 않으면 내리기는 항상 401입니다. 값은 `src/notebooks.ts`의 `LIMITS`와 `wrangler.toml`의 `[[ratelimits]]` 한곳에 모아 두었습니다.
- 테스트(`darkpyonix/hub/worker/test/notebooks_abuse.test.ts`): `test_fr_h19_size_limits`, `test_fr_h19_request_size_limit`, `test_fr_h19_quotas`, `test_fr_h19_anonymous_public_list_is_rate_limited_per_address`(`GET /users/{github_login}/notebooks`도 익명 읽기 한도 300/분), `test_fr_h19_rate_limits`, `test_fr_h19_report_and_takedown`, `test_fr_h19_reports_need_a_public_or_unlisted_notebook_and_a_valid_reason`, `test_fr_h19_reports_are_rate_limited_per_address`

### 허브에서 `Done`까지 남은 점검 (2026-11-13 감사, #21)
아래 요구사항은 Worker와 릴레이 호스트의 시험으로 확인할 수 있는 수용 기준이 모두 통과하지만, 남은 기준이 배포된 허브나 다른 저장소의 작업을 필요로 해서 `Agreed`로 둡니다(FR-H3은 #129로, FR-H1은 Rust가 만든 서명 벡터로 `Done`이 되어 표에서 뺐습니다). 각 항목이 확인되면 그 요구사항의 상태를 같은 변경에서 올립니다.

| 요구사항 | 남은 점검 | 필요한 것 |
|---|---|---|
| FR-H2 | 두 실제 기기(letify-link 기본, iroh 백엔드는 한 릴리스 동안)가 `<pkarr_url>?token=<조회 토큰>`로 Worker를 거쳐 서로를 찾고 연결(Rust가 만든 패킷 바이트는 `test_fr_h2_rust_made_packet_is_stored_and_served_byte_for_byte`가 확인함). 배포한 허브에서 살아 있는 허브 점검(아래) 통과. 무료 한도 안의 요청 예산(#132) | 배포된 Worker(또는 로컬 Worker)와 ember 연동 시험 |
| FR-H4 | 브라우저 ash가 공유를 연 기기의 전용 매니저에 붙음(길은 Q19). 메인 페이지가 `/s/<share_id>`를 내기 시작하면 Worker의 `deprecated` 연산 `/s/{share_id}`, `/ash/`와 `test_fr_h4_viewer_pages_are_served`를 걷어 냄 | Q19의 사용자 결정(#130), darkpyonix-ash의 공유 페이지(FR-H12) |
| FR-H5 | 실제 `darkpyonix.dev` 존에서 메인 서버가 `PUT /names/{name}/acme-challenge`로 Let's Encrypt 스테이징 인증서를 받음 | `CF_API_TOKEN`(그 존의 `Zone → DNS → Edit`만), `CF_ZONE_ID`, 배포된 Worker |
| FR-H6 | 실제 GitHub OAuth App으로 `https://api.darkpyonix.dev/auth/login` → 콜백 → `GET /me` 200 | GitHub OAuth App(콜백 `https://api.darkpyonix.dev/auth/callback`), `GITHUB_CLIENT_ID`, `GITHUB_CLIENT_SECRET`, 배포된 Worker |
| FR-H7 | `https://darkpyonix.dev/.well-known/org.flathub.VerifiedApps.txt`가 200 `text/plain`이고 Flathub 검증이 통과. 그 뒤 Worker의 `deprecated` 연산과 `flathub.test.ts`를 걷어 냄 | darkpyonix-ash 빌드와 Pages 배포, ash 저장소 변수 `FLATHUB_VERIFICATION_TOKEN` |
| FR-H12 | 배포 후 점검 스크립트(FR-H12 수용 기준 전체)와 darkpyonix-ash 시험 `test_fr_h12_*` 5건. 메인 페이지가 `/link`를 내기 시작하면 Worker의 `deprecated` 연산 `/link`를 걷어 냄 | darkpyonix-ash의 메인 페이지 구현(지금 없음), 배포 키 `PAGES_DEPLOY_KEY` |
| FR-H16 | darkpyonix-ash 시험 `test_fr_h16_*` 3건(지금 없음) | darkpyonix-ash의 노트북 보기 구현 |
| FR-H17 | `test_fr_h17_notebook_link_with_token_reaches_the_live_kernel`: 토큰이 있는 노트북 링크가 기기의 매니저에 붙어 실행(`execute`), 토큰 없이는 읽기 전용 | Q19의 사용자 결정(#130), darkpyonix-ash의 노트북 페이지, 전용 매니저가 도는 기기 |

**살아 있는 허브 점검(#21).** 배포한 허브(또는 로컬 `wrangler dev`)가 기기 쪽 계약을 지키는지는 스크립트 하나로 봅니다: `darkpyonix/hub/worker`에서 `npm run check:live -- [--url <API 주소>]`(기본 `https://api.darkpyonix.dev`, Node 22 이상, 의존성 없음). 사람이 할 일은 화면에 나온 링크를 열어 GitHub로 로그인하고 코드를 승인하는 한 번뿐입니다. 메인 페이지가 `/link`를 내기 전에는(FR-H12) 스크립트가 함께 보여 주는 API 호스트의 `/link?code=…`(Worker의 `deprecated` 페이지)를 엽니다. 스크립트는 한 번 쓰고 버리는 ed25519 키를 만들어 `client` 역할(권한이 가장 좁음)로 들어가고, 끝나면 그 기기를 스스로 지웁니다. 지운 키는 계정의 지운 기기 목록(FR-H11)에 한 줄 남습니다. 단계는 순서대로 다음과 같고, 하나가 틀리면 거기서 멈추고 종료 코드 1입니다(이미 받은 기기 토큰이 있으면 기기는 그래도 지웁니다).

| 단계 | 확인하는 것 | 요구사항 |
|---|---|---|
| `config` | `GET /config`가 200 JSON이고 `relay_urls`가 `[]`, `pkarr_url`과 `link_url`이 있음 | FR-H8, FR-H3 |
| `link` | `POST /device-links`가 201, 승인 전 `POST /device-links/{link_id}/token`이 202 | FR-H1 |
| `approve` | 사람이 `verification_uri_complete`를 열어 승인하면(로그인: FR-H6) 토큰 받기가 201 | FR-H1, FR-H6 |
| `devices` | 기기 토큰으로 `GET /devices`에 자기 엔드포인트 ID가 나옴 | FR-H1 |
| `publish` | 자기 키로 서명한 `_iroh` 패킷의 `PUT /pkarr/<z32>`가 204, 같은 패킷을 다시 올리면 409 | FR-H2 |
| `resolve` | `GET /pkarr/<z32>?token=<조회 토큰>`이 올린 바이트 그대로, 토큰 없이는 401, `GET /devices/{endpoint_id}/addresses`가 릴레이 URL과 직접 주소를 풀어 냄 | FR-H2, NFR-H2 |
| `watch` | `/config`에 `pkarr_watch`가 있으면 `since=0`의 감시가 그 레코드를 200으로, `since=<그 타임스탬프>&wait=1`은 204 | FR-H2 |
| `remove` | 자기 기기 토큰의 `DELETE /devices/{endpoint_id}`가 204, 그 뒤 같은 토큰은 401 `device_removed` | FR-H1 |

- 수용 기준: 이 저장소의 Worker를 상대로 스크립트가 모든 단계를 통과합니다(Worker 시험 안에서, 그리고 Node 22의 명령줄로 로컬 `wrangler dev`에 대해 2026-11-20 통과). 조회가 다른 바이트를 돌려주는 허브에서는 `resolve`에서 멈추고 실패를 알리며, 그래도 기기는 지웁니다. 실제 `https://api.darkpyonix.dev`에서 통과하는 것은 배포 후 확인합니다(#141).
- 테스트(`darkpyonix/hub/worker/test/live_check.test.ts`): `test_hub_live_check_passes_against_the_worker`, `test_hub_live_check_stops_at_the_failing_step_and_removes_its_device`

**사용자 준비물(2026-11-13, INTENT D23 뒤).** 허브 운영에 드는 것은 Cloudflare와 GitHub 두 곳뿐이고, 둘 다 무료입니다. 릴레이 VPS, 그 DNS 레코드·인증서, UDP 포트는 더는 필요 없습니다.

1. **Cloudflare(무료 플랜)**: `darkpyonix.dev` 존(이미 있음), 그 존에 Worker custom domain `api.darkpyonix.dev`, D1 데이터베이스 하나(`wrangler.toml`의 `database_id`가 아직 자리표시값), R2 버킷 `darkpyonix-notebooks`, 그리고 API 토큰 둘: 배포용(`wrangler deploy`가 쓰는 Workers·D1·R2 편집 권한)과 Worker 비밀값 `CF_API_TOKEN`(그 존의 `Zone → DNS → Edit`만, FR-H5). 존 ID는 Worker 비밀값 `CF_ZONE_ID`로 넣습니다. **알려 둘 것: Cloudflare는 R2를 켤 때 무료 한도 안에서도 결제 수단 등록을 요구합니다.** 결제 수단을 두지 않으려면 노트북 보관(FR-H14~H19)을 R2 없이 할 방법을 따로 정해야 합니다(PROJECT Q21, 사용자 확인 대기).
2. **GitHub OAuth App**: 콜백 `https://api.darkpyonix.dev/auth/callback`, Worker 비밀값 `GITHUB_CLIENT_ID`·`GITHUB_CLIENT_SECRET`(FR-H6).

그 밖의 Worker 비밀값 `OPERATOR_SECRET`은 계정이 아니라 사용자가 만드는 무작위 값입니다. `RELAY_SHARED_SECRET`은 필요 없습니다(#129에서 지움). 이 저장소 밖의 준비물(darkpyonix-ash의 배포 키 `PAGES_DEPLOY_KEY`, ash 저장소 변수 `FLATHUB_VERIFICATION_TOKEN`)은 GitHub와 Flathub 안의 무료 설정이고, 메인 서버의 포트 포워딩(Ember D36)은 사용자 각자의 공유기 설정이지 허브 운영 비용이 아닙니다.


## 11. 비기능 요구사항

### NFR-K1 인터프리터 범위 — `Done`
커널과 런타임 API는 CPython 3.8 이상 모든 마이너 버전에서 동작합니다. 테스트는 그 기계에 있는 모든 인터프리터(`DARKPYONIX_TEST_PYTHONS`, 기본은 PATH에서 찾은 `python3.*`)로 커널 테스트를 돌립니다.
- 테스트: `python` 픽스처로 매개변수화된 커널·런타임 테스트 39개(`tests/conftest.py`)
- 측정 기록 (2026-10-03, macOS arm64): `DARKPYONIX_TEST_PYTHONS`에 CPython 3.8.20, 3.9.6, 3.10.20, 3.11.10, 3.12.13, 3.13.0(intel64), 3.14.7, 3.15.0rc1을 넣어 39개 × 8개 인터프리터 = 312개 중 304개 통과, 8개는 `DARKPYONIX_SKIP_PERF=1`로 뺀 NFR-K3 측정입니다(NFR-K3는 따로 돌려 통과). 3.8·3.10·3.12는 `uv python install`로 `.scratch/` 아래에 받은 인터프리터입니다.
- 측정 기록 (2026-11-05, 맥미니 M 시리즈, 부하 평균 약 2.8, 디버그 빌드, `cargo test -p darkpyonix --test manager_latency`): 구독자가 새 연결로 SSE를 받아 커널이 소켓을 넘겨받고(FR-M6), 20줄이 도착한 뒤 매니저를 멈춰도 나머지 줄이 모두 도착하는 것까지 시험이 단언한다. 10 ms 간격 200줄에서 p50 30 ms, p99 59 ms, 최대 59 ms다(50 ms 병합 창 포함, 중계 때의 p99 61 ms와 같은 수준).

### NFR-K2 표준 라이브러리 전용 — `Done`
`darkpyonix/kernel/*.py`(런타임 API와 커널 프로세스 모듈), `darkpyonix/kernel/format/`의 모든 import가 표준 라이브러리임을 테스트가 AST로 확인합니다(`sys.stdlib_module_names`, 3.8용 고정 목록 병행). 예외는 `darkpyonix/kernel/_mplbackend.py` 하나입니다. 사용자 코드가 pyplot을 import할 때 matplotlib이 직접 불러오는 백엔드 모듈이라 `matplotlib`을 import할 수 있고(FR-X6), 다른 커널 코드는 이 모듈을 import하지 않습니다.
- 테스트: `test_nfr_k2_kernel_imports_stdlib_only`, `test_nfr_k2_no_kernel_code_imports_the_matplotlib_backend`
- 개정안 (`Agreed`, [user, 2026-11-22], FR-F8~F13, INTENT D14·D25): `importlib.import_module` 호출은 문자열 상수 인자만 쓰고, 그 값이 허용 목록(`yaml`, 그리고 1.0 이후 interop 도입 시 `cppyy`)에 있을 때만 허용합니다. 위치는 `darkpyonix/kernel/_data.py`(`yaml`)와 `darkpyonix/kernel/_interop.py`(1.0 이후 `cppyy`)의 함수 본문으로 한정합니다. 정적 `import` 문의 규칙은 그대로입니다. 테스트: `test_nfr_k2_dynamic_imports_are_allowlisted`

### NFR-K3 출력 오버헤드 — `Done`
`print`를 100,000번 하는 셀의 실행 시간이 같은 인터프리터의 일반 실행 대비 1.5배를 넘지 않습니다. 구독자가 느려도 메인 스레드가 막히지 않습니다(출력 큐 상한을 넘으면 기록은 계속하되 실시간 이벤트를 합칩니다).
- 측정 기록 (2026-10-03, macOS arm64, `test_nfr_k3_print_overhead`): 셀 안 100,000번 `print`를 파이프로 출력하는 일반 실행과 비교, 5회 중 최솟값의 프로세스 CPU 시간 비율은 3.9 1.08, 3.11 1.17, 3.13 1.24, 3.14 1.42, 3.15 1.21입니다. 측정 당시 머신의 부하 평균이 100을 넘어 벽시계 시간은 같은 측정 안에서도 0.7~8배로 흔들렸으므로 판정에 쓰지 않았습니다. 한가한 머신에서 벽시계 시간을 다시 재야 `Done`이 됩니다.
- 측정 기록 (2026-10-03 14:2x, 맥미니 M 시리즈, 부하 평균 약 4.5, `test_nfr_k3_print_overhead` 3회): 벽시계 시간 비율(5회 중 최솟값끼리)은 3.8 1.17~1.23, 3.9 1.07~1.23, 3.10 1.11~1.13, 3.11 1.12~1.24, 3.12 1.14~1.16, 3.13 1.06~1.15, 3.14 1.14~1.19, 3.15 1.08~1.14로 모두 1.5배 이하입니다. 100,000줄 일반 실행은 16~25 ms였습니다.

### NFR-K4 시작 시간 — `Done`
커널 시작(프로세스 실행부터 announce까지)은 기준 기계(맥미니 M 시리즈)에서 300 ms 이하입니다. 측정점은 프로세스를 실행한 순간부터 멀티캐스트 그룹의 리스너가 그 커널의 첫 announce를 받은 순간까지입니다.
- 측정 기록 (2026-10-05, 맥미니 M 시리즈, 부하 평균 약 2): `bootstrap_command`로 프로세스를 실행한 순간부터 그룹 소켓의 리스너가 그 pid의 첫 announce 데이터그램을 받을 때까지, 7회 중앙값이 3.11 54 ms, 3.13 55 ms, 3.14 46 ms, 시스템 `/usr/bin/python3` 63 ms입니다. 측정 스크립트는 `.scratch/k4/measure.py`(커밋하지 않음)입니다.
- 이전 기록 (2026-10-03): 측정점이 등록 파일이 생긴 순간(첫 announce 직전)이었고 3.8 38 ms, 3.9 63 ms, 3.11 54 ms, 3.12 39 ms, 3.13 56 ms, 3.14 46 ms였습니다. 같은 인터프리터의 `python -c pass`는 13~22 ms였습니다.
- 참고: Rust 매니저의 `ensure()`는 처음에 300~344 ms였습니다. 커널을 띄우기 전에 보내는 표적 멀티캐스트 질의가 없는 커널을 기다리느라 늘 200 ms(`QUERY_TIMEOUT`)를 썼기 때문입니다. 질의를 없앤 뒤(FR-M2, `fr_m2_ensure_starts_the_interpreter_without_a_discovery_wait`) 호출부터 인터프리터 실행까지 5~8 ms, 전체 92~120 ms입니다(2026-10-03, 부하 평균 약 1.5, `/usr/bin/python3` 셈은 Xcode 셈 때문에 170~600 ms).

### NFR-M1 발견 지연 — `Done`
매니저의 커널 목록 조회는 커널 20개에서 300 ms 이하입니다.
- 테스트: Rust `test_nfr_m1_list_kernels_with_20_real_kernels_within_300_ms`(`darkpyonix/manager/crates/darkpyonix/tests/manager_latency.rs`, 실제 커널 20개, 캐시·`refresh=true`·새 매니저의 첫 조회)
- 측정 기록 (2026-10-03, 맥미니 M 시리즈, 부하 평균 약 1.3, 디버그 빌드): 커널 20개에서 캐시 조회 p50 2.2 ms·p99 4.9 ms, `refresh=true` p50 3.9 ms·p99 5.1 ms, 새 매니저의 첫 조회 p50 4.6 ms·최대 4.7 ms입니다.

### NFR-M2 이벤트 지연 — `Done` (넘긴 스트림으로 재측정 2026-11-05)
커널의 출력이 SSE 구독자에게 도달하기까지 p99 100 ms 이하입니다(스트림 병합 50 ms 포함). 스트림 넘김(FR-M6) 뒤에는 커널이 구독자 소켓에 직접 쓰므로 그 경로로 다시 잽니다. 아래 기록은 매니저가 중계하던 구현의 값입니다.
- 테스트: Rust `test_nfr_m2_output_reaches_an_sse_subscriber_within_100_ms_p99`(`darkpyonix/manager/crates/darkpyonix/tests/manager_latency.rs`, 실제 커널의 `print` 시각부터 SSE 수신까지)
- 측정 기록 (2026-10-03, 맥미니 M 시리즈, 부하 평균 약 1.3, 디버그 빌드): 10 ms 간격 200줄에서 p50 31 ms, p99 61 ms, 최대 63 ms입니다(50 ms 병합 창 포함).

### NFR-M3 문서와 코드의 일치 — `Done`
매니저가 실제로 답하는 경로·메서드·응답 코드가 `docs/api/manager.openapi.yaml`과 같습니다. 구현 언어와 무관하게, 테스트는 모든 연산을 HTTP로 불러 문서에 있는 상태 코드로만 답하는지 확인합니다(`test_nfr_m3_every_operation_answers_with_a_documented_status`). 예외: API 문서 페이지(`/docs/`, `/docs/manager.openapi.yaml`, `/docs/hub.openapi.yaml`)는 계약 밖의 정적 파일입니다. 설계했지만 아직 구현하지 않은 연산은 OpenAPI에 `x-darkpyonix-status: planned`와 `x-darkpyonix-issue: <번호>`를 달아 둡니다. 테스트는 이 연산을 서빙 검사에서 빼고, 대신 404로 답하는지 확인합니다. 그래서 연산을 구현한 변경에서 `planned` 표시를 지우지 않으면 테스트가 실패합니다(#56).
- 테스트: Rust `test_nfr_m3_every_operation_answers_with_a_documented_status`, `test_nfr_m3_documented_statuses_with_a_live_kernel_and_dedicated_mode`, `test_nfr_m3_undocumented_methods_are_not_served`(`darkpyonix/manager/crates/dpx-server/tests/openapi.rs`) 기준 `test_nfr_m3_every_operation_answers_with_a_documented_status`

### NFR-H1 종단 간 암호화 — `Done` (2026-11-13 INTENT D23로 범위가 바뀜: 허브는 중계하지 않음)
허브는 기기 사이 트래픽의 경로에 있지 않습니다(INTENT D23). Cloudflare Worker(`api.darkpyonix.dev`)는 서명된 주소 레코드와 메타데이터만 다루고, 기기 사이 바이트를 나르는 연산이 없습니다. 기기 사이 연결은 끝단끼리 암호화합니다(letify-link의 Noise IK, iroh 백엔드는 QUIC TLS 1.3. 상대 인증은 양쪽의 ed25519 키). 중계하는 곳은 사용자의 메인 서버이고, 그곳이 암호문만 본다는 것은 Ember가 확인합니다(Ember FR-N2, FR-N3, FR-F6). 허브가 TLS를 끝내는 구성(FR-H5 방식 B)은 두지 않습니다.
- 수용 기준: Worker의 라우트(OpenAPI와 정확히 같음, `test_hub_every_worker_route_is_documented_and_vice_versa`) 가운데 기기 사이 데이터를 받아 다른 기기로 넘기는 것이 없습니다. 주소 레코드(FR-H2)와 공유 해석(FR-H4)은 메타데이터이고, 공유 토큰은 URL 조각이라 허브로 오지 않습니다.
- 테스트: `test_hub_every_worker_route_is_documented_and_vice_versa`(`darkpyonix/hub/worker/test/openapi.test.ts`, 로컬 `npm test` 2026-11-13 통과)와 OpenAPI 연산 목록.
- 옛 범위(2026-11-13까지): 허브 릴레이(`relay.darkpyonix.dev`)가 암호문만 본다는 것을 `test_nfr_h1_relay_sees_only_ciphertext`(`darkpyonix/hub/server/tests/hub/nfr_h1.rs`, develop `1bff9b5`의 CI Test 실행 42324439510 통과)로 확인했습니다. 릴레이 호스트와 함께 #129에서 지웠고, 중계하는 메인 서버가 암호문만 보는지는 Ember(FR-N2, FR-N3)가 확인합니다.

### NFR-H2 토큰 노출 최소화 — `Done` (구현됨 #21, 수용 기준 전부를 Worker 시험이 확인: 로컬 `npm test` 118건 통과 2026-11-13)
iroh의 기본 `PkarrResolver`는 헤더를 붙일 수 없어서 `GET /pkarr/{key}`의 자격 증명이 URL 쿼리(`?token=`)로 갑니다. URL은 로그·프록시·크래시 보고에 남기 쉬우므로 그 자리에 계정 권한이 있는 토큰을 두지 않습니다(Ember FR-N2 연동 중 보고, 2026-10-03).
- **조회 토큰(`dpr_…`).** 기기 링크를 받을 때(`POST /device-links/{link_id}/token`의 201) 기기 토큰과 함께 `resolve_token`을 하나 받습니다. 조회 토큰은 같은 계정 기기의 `GET /pkarr/{key}`에만 쓰이고(쿼리 또는 `Authorization: Bearer`), 다른 연산에서는 자격 증명이 아닙니다(401). 해시로만 저장합니다. 기기는 `POST /me/resolve-token`(자기 기기 토큰, 헤더)으로 새 조회 토큰을 받을 수 있고, 그러면 이전 조회 토큰은 즉시 무효입니다(교체). 지운 기기의 조회 토큰은 401 `device_removed`입니다.
- **쿼리의 기기 토큰은 받지 않습니다.** `?token=`에 기기 토큰(`dpd_…`)을 넣으면 401 `invalid_credentials`입니다. 기기 토큰과 세션은 헤더·쿠키로만 받습니다.
- **로그.** Worker 코드는 요청 URL, 쿼리, `Authorization` 헤더를 로그로 남기지 않습니다(예외 처리기는 예외만 남김). `wrangler.toml`은 Workers Logs의 호출 로그(요청 URL을 기록함)를 끄고(`[observability.logs] invocation_logs = false`), `console` 로그만 남깁니다. 운영자는 이 Worker에 요청 URL 필드를 담는 Logpush를 켜지 않습니다.
- 수용 기준: 링크로 받은 조회 토큰으로 `?token=` 조회가 200이고, 같은 조회 토큰으로 `GET /devices`·`GET /me`는 401입니다. 쿼리의 기기 토큰은 401 `invalid_credentials`입니다. 조회 토큰을 교체하면 이전 것은 401이고 새 것은 200입니다. 지운 기기의 조회 토큰은 401 `device_removed`입니다. 조회 요청(성공, 401, 404, 처리되지 않은 예외)을 처리하는 동안 Worker가 쓰는 `console` 출력에 토큰이 나타나지 않습니다. `wrangler.toml`의 호출 로그 설정이 꺼져 있습니다.
- 테스트(`darkpyonix/hub/worker/test/tokens.test.ts`): `test_nfr_h2_resolve_token_reads_records_and_nothing_else`, `test_nfr_h2_query_refuses_device_tokens`, `test_nfr_h2_resolve_token_rotates`, `test_nfr_h2_removed_device_resolve_token_is_device_removed`, `test_nfr_h2_worker_never_logs_the_query`, `test_nfr_h2_invocation_logs_are_off`

### NFR-V1 버전 없는 REST API — `Done`
INTENT D16. 매니저와 허브의 REST 경로에는 버전 조각(`v1`, `v2`, …)이 없습니다. 매니저는 `/api/...`, 허브는 접두 없이 `/devices`, `/config`처럼 씁니다. 계약은 더하기만 합니다: 필드·선택 요청 필드·경로·오류 `code`를 더할 수 있고, 있는 것의 이름·타입·뜻을 바꾸거나 지우지 않습니다. 클라이언트는 모르는 필드를 무시합니다. 바꿔야 하면 새 필드나 경로를 더하고 옛것은 OpenAPI에서 `deprecated: true`로 남깁니다.
- 수용 기준: `docs/api/manager.openapi.yaml`과 `docs/api/hub.openapi.yaml`의 어떤 경로에도 `v<숫자>` 조각이 없습니다. 예전 버전 경로(`/api/v1/manager`, `/v1/config`)는 404입니다.
- 테스트: `test_nfr_v1_no_version_segment_in_any_rest_path`(`tests/test_nfr_v1_rest_paths.py`), `test_nfr_v1_versioned_manager_path_is_not_served`(`darkpyonix/manager/crates/dpx-server/tests/api.rs`), `test_nfr_v1_versioned_hub_path_is_not_served`(`darkpyonix/hub/worker/test/config.test.ts`)

### NFR-H3 남의 노트북 내용 격리 — `Done`
호스팅한 노트북의 출력, 라이브 커널의 출력, 마크다운 안의 HTML, ash가 브라우저에서 돌리는 코드(Pyodide 등)는 모두 남이 쓴 것입니다. 메인 페이지 출처(`https://darkpyonix.dev`)는 API에 자격 증명을 실을 수 있으므로(FR-H13), 이것들은 메인 페이지 출처에서 돌지 않습니다(INTENT D15 개정).
- 스크립트가 돌 수 있는 내용은 `sandbox="allow-scripts"`(그 밖의 허용은 필요한 것만, **`allow-same-origin`은 절대 없음**) iframe 안에서만 돌립니다. 그 iframe은 `srcdoc`이나 `blob:`이 아니라 메인 페이지가 내는 렌더러 페이지 `https://darkpyonix.dev/sandbox/`를 읽고, 그릴 내용은 `postMessage`로 받습니다. `srcdoc`·`blob:` 문서는 메인 페이지의 CSP를 물려받아 출력 안의 인라인 스크립트(Plotly, Bokeh 등)가 막히지만, 따로 읽은 렌더러 페이지는 자기 CSP를 가집니다. 렌더러를 별도 등록 도메인으로 옮기는 것은 그 URL 하나만 바꾸면 되도록 둡니다. 그 iframe의 출처는 opaque(`null`)이므로 프런트의 DOM·저장소·쿠키에 닿지 못하고, 그 iframe의 요청에는 교차 사이트 규칙이 걸려 `SameSite=Lax` 세션 쿠키가 실리지 않으며, API는 `null` 출처에 CORS를 열지 않습니다(FR-H13).
- API의 노트북 본문 응답은 문서로 실행되지 않는 헤더를 붙입니다(FR-H14). 별도 콘텐츠 호스트나 R2 공개 버킷으로 본문을 내지 않습니다.
- **열린 질문(PROJECT Q18): 사용자 콘텐츠 도메인.** 렌더러 iframe을 `darkpyonix.dev`와 다른 등록 도메인(예: `darkpyonix-usercontent.dev`, 이름 미정)에서 띄울지 정하지 않았습니다. opaque 샌드박스는 메인 페이지의 DOM·저장소·API 쿠키를 지키지만, 같은 사이트 안에 남는 것(Safe Browsing 판정이 `darkpyonix.dev` 전체에 걸릴 위험, 브라우저에 따라 같은 프로세스, 그 프레임 안의 피싱 화면)과 opaque 출처의 제약(저장소·서비스 워커 없음)은 풀지 못합니다. 정해지면 이 항목과 FR-H12의 `frame-src`를 고칩니다.
- 사용자 이름 서브도메인(`<name>.darkpyonix.dev`, FR-H5)은 같은 사이트의 남의 서버입니다. 세션 쿠키는 `__Host-`라 그 서브도메인이 덮어쓸 수 없고, 출처 검사가 그 서브도메인의 쿠키 쓰기를 막습니다(FR-H13).
- 수용 기준: `text/html` 출력으로 `<script>`가 `document.cookie`, `parent.document`, `localStorage`를 읽고 `fetch("https://api.darkpyonix.dev/me", {credentials: "include"})`를 부르는 노트북을 열었을 때, 앞의 셋은 예외나 빈 값이고, API 요청은 쿠키 없이 `Origin: null`로 도착해 401이며 응답을 읽지 못합니다. 같은 내용을 API 본문 주소로 직접 열면 내려받기가 되고 실행되지 않습니다.
- 테스트: darkpyonix-ash 브라우저 시험 `test_nfr_h3_untrusted_output_cannot_reach_the_front_or_the_api`, `test_nfr_h3_sandbox_frame_uses_allow_scripts_only_and_loads_sandbox_url`, `test_nfr_h3_sandbox_frame_rejects_blob_data_srcdoc_and_oversized_html`(`DarkPyonix/darkpyonix-ash` `packages/starboard-notebook/test/share/sandbox.test.ts`, PR #9 / `6f863f8`), Worker `test_nfr_h3_null_origin_gets_no_cors`, `test_nfr_h3_sandboxed_frame_api_call_is_unauthorized_and_unreadable`(`darkpyonix/hub/worker/test/cors.test.ts`), 본문 주소 직접 열기는 `test_fr_h14_content_responses_cannot_render_as_documents`
  - 검증 범위: Worker 시험은 렌더러 프레임이 보내는 요청(`Origin: null`, 쿠키 없음)에 API가 401로 답하고 CORS 헤더를 내지 않음을 확인하고, darkpyonix-ash의 헤드리스 Chromium 시험(`test_nfr_h3_untrusted_output_cannot_reach_the_front_or_the_api`)은 `/sandbox/` 프레임(`sandbox="allow-scripts"`, `allow-same-origin` 없음) 안의 `document.cookie`·`parent.document`·`localStorage` 차단, 쿠키 없는 `Origin: null` API 호출 차단, 본문 직접 열기의 다운로드 전환을 끝까지 검증합니다.

## 12. 프로토콜 요구사항

### PR-1 DKP/1 프레임 — `Done`
PROTOCOL §3.1. 64 MiB를 넘는 프레임은 거절합니다.
- 테스트: `test_pr_1_oversized_frame_is_refused`, `test_pr_1_frame_too_large_closes_connection`

### PR-2 핸드셰이크 — `Done` (유닉스 소켓 채널과 Windows 파이프 채널 #80 통과, Windows CI 실행 42115113942·42320659374 확인)
PROTOCOL §3.2. 상대 계정 확인(FR-A1)이 먼저이고, 그다음 `hello`/`auth`/`welcome`입니다. 5초 제한. 비밀값이 없으므로 상수 시간 비교도 없습니다.
- 테스트: `test_pr_2_handshake_times_out`, `test_pr_2_handshake_times_out_on_a_windows_pipe`(Windows 전용, #80)

### PR-3 이벤트 재전송 — `Done`
PROTOCOL §3.4. 링 버퍼와 `replay_truncated`. 읽지 않는 구독자가 있어도 이벤트를 내는 쪽은 막히지 않습니다(클라이언트별 송신 버퍼, 64 MiB를 넘으면 그 클라이언트를 끊음).
- 테스트: `test_pr_3_subscribe_replays_since_and_streams_live`, `test_pr_3_replay_truncated_when_ring_overflows`, `test_pr_3_ring_is_bounded_by_bytes`, `test_slow_subscriber_does_not_block_append`
- 측정 기록: 이벤트 append → 루프백 클라이언트 수신 지연, 1,000개 기준 p50 약 0.04–0.15 ms, p99 0.1–3.4 ms (맥미니, 다른 작업으로 load average 약 31인 상태, Python 3.13; 3.9·3.11도 p99 0.4–4.2 ms). `test_event_latency_p99`

### PR-4 호환성 — `Done`
모르는 필드는 무시하고, 필드 추가는 버전을 올리지 않습니다. 의미를 바꾸는 변경은 `dkp` 버전을 올립니다.
- 테스트: `test_pr_4_unknown_fields_are_ignored`, `test_pr_4_unknown_dkp_version_gets_error_and_close`(PROTOCOL §1: `dkp`가 없거나 1이 아닌 제어 프레임은 인증 전후 모두 `error`(`bad_request`)를 받고 연결이 닫힘)

### PR-5 스트림 넘김 `adopt` — `Done` (사용자 결정 2026-10-03, 구현됨 #47, POSIX `fd`와 Windows `share`, Windows 종단 시험 통과: CI 실행 42115113942)
PROTOCOL §3.7.1–§3.7.3. POSIX는 제어 채널인 유닉스 도메인 소켓 위에서 `adopt` 프레임 직후 `SCM_RIGHTS`로 FD 하나, Windows는 제어 파이프 위 `share`에 `WSAPROTOCOL_INFOW`의 base64, 퍼 나르기는 소켓 쌍의 한쪽입니다. 커널은 파이썬 3.8에서도 되도록 `socket.recvmsg`로 받습니다(`recv_fds` 없음).
- 수용 기준: Windows 파이프로 온 `transport: "fd"`는 `bad_request`입니다. FD 없이 온 `adopt`는 `bad_request`입니다. `adopt`가 성공하면 `stream_id`를 돌려줍니다.
- 테스트: `test_pr_5_adopt_fd_over_unix_socket`, `test_pr_5_adopt_pump_end_of_a_socketpair`, `test_pr_5_adopt_without_fd_is_bad_request`, `test_pr_5_adopt_with_share_transport_is_bad_request_on_a_unix_socket`, `test_pr_5_adopt_with_an_unparsable_request_is_bad_request`. `test_pr_5_adopt_over_a_windows_pipe_needs_a_valid_share`(Windows 전용, #80. 파이프의 `fd`와, 공유 소켓 바이트가 없거나 틀린 `share`·`pump`는 `bad_request`). 성공하는 `share` 넘김은 `test_fr_k9_adopted_socket_on_windows`(`tests/test_fr_k9_windows_handoff.py`)

### PR-6 공유 철회 `streams.close` — `Done`
PROTOCOL §3.7.4. `streams.close {share_id}`는 그 `share_id` 라벨의 넘겨받은 스트림을 모두 닫고 `{closed}`를 돌려줍니다.
- 테스트: `test_pr_6_streams_close_by_share_id`

### PR-7 커널 토큰 메서드 `tokens.*` — `Done` (사용자 결정 2026-10-04, #48, develop CI 실행 42320659374 통과)
PROTOCOL §3.3, §6. `tokens.issue`, `tokens.verify`, `tokens.revoke`, `tokens.list`. 토큰 값은 `tokens.issue`의 응답에만 나오고, `tokens.list`는 토큰 값과 해시를 주지 않습니다. 모르는 `kind`나 능력 이름은 `bad_request`입니다.
- 테스트: `test_pr_7_issue_returns_the_token_once`, `test_pr_7_list_never_returns_tokens`, `test_pr_7_unknown_capability_is_bad_request`, `test_pr_7_methods_travel_over_dkp`, `test_fr_a5_tokens_survive_a_new_kernel_process`, `test_fr_k10_store_holds_hashes_only_and_is_private`, `test_fr_a5_file_deleted_removes_the_store`, `test_fr_a5_revoke_closes_streams_and_reissue_gives_a_new_token`, `test_fr_a6_expired_share_is_not_valid`
