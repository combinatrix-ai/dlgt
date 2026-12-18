#!/bin/sh
# A stand-in for `codex app-server` speaking JSON-RPC lines on stdio, driven
# by prompt keywords:
#   hold*          stay busy until interrupted or steered
#   ask*           request approval for a command, then report the decision
#   review-deny*   report that the provider's reviewer denied an action, then
#                  finish
#   unsolicited*   finish, then start a turn nobody submitted and hold it
#                  until interrupted
#   queue*         ask a form, then an approval, and read nothing more until
#                  DLGT_FAKE_QUEUE_RESUME exists; once
#                  DLGT_FAKE_QUEUE_WITHDRAW exists, withdraw the approval and
#                  ask again under its request ID. Meanwhile, each time
#                  <DLGT_FAKE_UNREAD>.ask exists, write the number of bytes
#                  waiting unread on stdin to DLGT_FAKE_UNREAD and remove the
#                  .ask file
# DLGT_FAKE_HOLD_INITIALIZE=<path> answers initialize only once <path> exists.
# Before it acknowledges turn/start number N (counted per process):
#   DLGT_FAKE_FOREIGN_COMPLETION_AT_TURN=N   reports that another turn completed
#   DLGT_FAKE_NOTIFY_BEFORE_ACK_AT_TURN=N    reports the whole turn N
#   DLGT_FAKE_HOLD_ACK_AFTER_REPORT=<path>   then acknowledges it only once
#                                            <path> exists
#   DLGT_FAKE_FOREIGN_TURN_BEFORE_ACK_AT_TURN=N
#                                            then reports another whole turn
#   DLGT_FAKE_START_AFTER_ACK=1              and at once after the
#                                            acknowledgement starts a turn
#                                            nobody submitted, held until
#                                            interrupted
#   DLGT_FAKE_LARGE_END_BEFORE_ACK=<bytes>   ending turn N with a final
#                                            message of that many bytes
#   DLGT_FAKE_FOREIGN_ENDS_BEFORE_ACK=<count>x<bytes>
#                                            then reports the ends of that
#                                            many other turns, each with a
#                                            final message of that many bytes
# DLGT_FAKE_THREAD_READ_ENDED_AFTER=N makes thread/read, after its first N
# reads since the last turn/start, report each turn that ended completed and,
# while a turn runs, that turn in progress and the thread active; with no turn
# running the thread is idle. With DLGT_FAKE_START_AFTER_ENDED_READ=1 the
# first such read with no turn running is followed, in the same write, by the
# start of a turn nobody submitted, held until interrupted.
# DLGT_FAKE_FOREIGN_ERROR_AT_TURN=N reports errors of another turn while turn
# N runs.
# DLGT_FAKE_REJECT_FINISHED_INTERRUPT=1 refuses turn/interrupt for a turn that
# already ended; DLGT_FAKE_FINISH_BEFORE_INTERRUPT=1 ends a held turn on its
# own just before it reads the interrupt.
# DLGT_FAKE_THREAD_READ_AFTER_REFUSAL=<status>[,<status>...] makes each
# thread/read after a refused turn/interrupt report the refused turn with the
# next status, the last one repeating: inProgress with the thread active, any
# other status with the thread idle.
# DLGT_FAKE_SERVER_REQUEST_ID=<id> asks every approval or form under the one
# request ID <id> instead of a fresh one per turn.
# DLGT_FAKE_WITHDRAW_FILE=<path> withdraws the first approval or form once
# <path> exists, then ends its turn.

if [ -n "${DLGT_FAKE_PID_LOG:-}" ]; then
  printf '%s\n' "$$" >>"$DLGT_FAKE_PID_LOG"
fi
if [ -n "${DLGT_FAKE_CODEX_LOG:-}" ]; then
  printf 'args: %s\n' "$*" >>"$DLGT_FAKE_CODEX_LOG"
fi
if [ -n "${DLGT_FAKE_CODEX_PID_FILE:-}" ]; then
  printf '%s\n' "$$" >"$DLGT_FAKE_CODEX_PID_FILE"
fi

thread=thread-$$
turn=
turns=0
finished=
holding=0
asking=0
reads=0
refused=

reply() {
  printf '{"id":%s,"result":%s}\n' "$id" "$1"
}
notify() {
  printf '{"method":"%s","params":%s}\n' "$1" "$2"
}
text_of() {
  printf '%s' "$line" | sed -n 's/.*"text":"\([^"]*\)".*/\1/p'
}
finish() {
  item="{\"type\":\"agentMessage\",\"id\":\"msg-$turns\",\"text\":\"$1\"}"
  notify item/completed "{\"threadId\":\"$thread\",\"turnId\":\"$turn\",\"item\":$item}"
  notify turn/completed "{\"threadId\":\"$thread\",\"turn\":{\"id\":\"$turn\",\"status\":\"completed\",\"items\":[$item]}}"
  finished="$finished $turn"
  holding=0
}
server_request() {
  printf '%s' "${DLGT_FAKE_SERVER_REQUEST_ID:-srv-$turns}"
}
# Ask approval of the command the second argument names, as the item the
# first argument names.
ask_approval() {
  printf '{"id":"%s","method":"item/commandExecution/requestApproval","params":{"threadId":"%s","turnId":"%s","itemId":"%s","startedAtMs":1,"command":"%s","cwd":"/work","reason":"writes outside the workspace"}}\n' \
    "$(server_request)" "$thread" "$turn" "$1" "$2"
}
withdraw_when_asked() {
  [ -n "${DLGT_FAKE_WITHDRAW_FILE:-}" ] || return 0
  (
    while [ ! -e "$DLGT_FAKE_WITHDRAW_FILE" ]; do sleep 0.02; done
    notify serverRequest/resolved "{\"threadId\":\"$thread\",\"requestId\":\"$(server_request)\"}"
    finish withdrawn
  ) &
  unset DLGT_FAKE_WITHDRAW_FILE
}
# Report the ends of the turns named after the first argument, each with a
# final message of that many bytes.
large_ends() {
  python3 -c '
import json, sys
thread, size = sys.argv[1], int(sys.argv[2])
for turn in sys.argv[3:]:
    item = {"type": "agentMessage", "id": "msg-" + turn, "text": "Z" * size}
    end = {"threadId": thread, "turn": {"id": turn, "status": "completed", "items": [item]}}
    print(json.dumps({"method": "turn/completed", "params": end}, separators=(",", ":")))
' "$thread" "$@"
}
report_unread() {
  [ -n "${DLGT_FAKE_UNREAD:-}" ] && [ -e "$DLGT_FAKE_UNREAD.ask" ] || return 0
  python3 -c 'import fcntl, struct, termios; print(struct.unpack("i", fcntl.ioctl(0, termios.FIONREAD, bytes(4)))[0])' \
    >"$DLGT_FAKE_UNREAD"
  rm -f "$DLGT_FAKE_UNREAD.ask"
}
finish_empty() {
  notify turn/completed "{\"threadId\":\"$thread\",\"turn\":{\"id\":\"$turn\",\"status\":\"completed\",\"items\":[]}}"
  finished="$finished $turn"
  holding=0
}

while IFS= read -r line; do
  if [ -n "${DLGT_FAKE_CODEX_LOG:-}" ]; then
    case "$line" in
      *'"method":"thread/start"'* | *'"method":"thread/resume"'*)
        printf '%s\n' "$line" >>"$DLGT_FAKE_CODEX_LOG"
        ;;
      *'"method":"turn/steer"'* | *'"method":"turn/interrupt"'* | *'"id":"srv-'*'"result"'*)
        printf '%s\n' "$line" >>"$DLGT_FAKE_CODEX_LOG"
        ;;
    esac
  fi
  id=$(printf '%s' "$line" | sed -n 's/^{"id":\([0-9][0-9]*\),.*/\1/p')
  case "$line" in
    *'"id":"form-queue"'*) ;;
    *'"result":{"decision":'* | *'"result":{"action":"accept"'*)
      asking=0
      notify serverRequest/resolved "{\"threadId\":\"$thread\",\"requestId\":\"$(server_request)\"}"
      case "$line" in
        *'"decision":"accept"'*) finish allowed ;;
        *'"action":"accept"'*)
          name=$(printf '%s' "$line" | sed -n 's/.*"name":"\([^"]*\)".*/\1/p')
          count=$(printf '%s' "$line" | sed -n 's/.*"count":\([0-9][0-9]*\).*/\1/p')
          finish "form:$name:$count"
          ;;
        *) finish denied ;;
      esac
      ;;
    *'"method":"initialize"'*)
      if [ -n "${DLGT_FAKE_HOLD_INITIALIZE:-}" ]; then
        while [ ! -e "$DLGT_FAKE_HOLD_INITIALIZE" ]; do sleep 0.02; done
      fi
      reply '{}'
      ;;
    *'"method":"thread/start"'*)
      reply "{\"thread\":{\"id\":\"$thread\"},\"model\":\"fake-codex\"}"
      notify thread/started "{\"thread\":{\"id\":\"$thread\"}}"
      ;;
    *'"method":"thread/resume"'*)
      thread=$(printf '%s' "$line" | sed -n 's/.*"threadId":"\([^"]*\)".*/\1/p')
      reply "{\"thread\":{\"id\":\"$thread\"},\"model\":\"fake-codex\"}"
      ;;
    *'"method":"thread/read"'*)
      if [ -n "${DLGT_FAKE_THREAD_READ_LOG:-}" ]; then echo read >>"$DLGT_FAKE_THREAD_READ_LOG"; fi
      reads=$((reads + 1))
      if [ -n "$refused" ] && [ -n "${DLGT_FAKE_THREAD_READ_AFTER_REFUSAL:-}" ]; then
        status=${DLGT_FAKE_THREAD_READ_AFTER_REFUSAL%%,*}
        case "$DLGT_FAKE_THREAD_READ_AFTER_REFUSAL" in
          *,*) DLGT_FAKE_THREAD_READ_AFTER_REFUSAL=${DLGT_FAKE_THREAD_READ_AFTER_REFUSAL#*,} ;;
        esac
        thread_status=idle
        [ "$status" = inProgress ] && thread_status=active
        reply "{\"thread\":{\"status\":{\"type\":\"$thread_status\"},\"turns\":[{\"id\":\"$refused\",\"status\":\"$status\",\"items\":[]}]}}"
      elif [ -n "${DLGT_FAKE_THREAD_READ_ENDED_AFTER:-}" ] \
        && [ "$reads" -gt "$DLGT_FAKE_THREAD_READ_ENDED_AFTER" ]; then
        recorded=
        for ended_turn in $finished; do
          recorded="$recorded${recorded:+,}{\"id\":\"$ended_turn\",\"status\":\"completed\",\"items\":[{\"type\":\"agentMessage\",\"id\":\"msg-read\",\"text\":\"recovered:$ended_turn\"}]}"
        done
        thread_status=idle
        if [ "$holding" = 1 ]; then
          thread_status=active
          recorded="$recorded${recorded:+,}{\"id\":\"$turn\",\"status\":\"inProgress\",\"items\":[]}"
        fi
        record="{\"thread\":{\"status\":{\"type\":\"$thread_status\"},\"turns\":[$recorded]}}"
        if [ -n "${DLGT_FAKE_START_AFTER_ENDED_READ:-}" ] && [ "$holding" = 0 ]; then
          unset DLGT_FAKE_START_AFTER_ENDED_READ
          turns=$((turns + 1))
          turn=turn-$turns
          holding=1
          printf '{"id":%s,"result":%s}\n{"method":"turn/started","params":{"threadId":"%s","turn":{"id":"%s","items":[]}}}\n' \
            "$id" "$record" "$thread" "$turn"
        else
          reply "$record"
        fi
      else
        reply '{"thread":{"status":{"type":"active"},"turns":[]}}'
      fi
      ;;
    *'"method":"model/list"'*) reply '{"data":[{"id":"fake-codex"}],"nextCursor":null}' ;;
    *'"method":"turn/start"'*)
      turns=$((turns + 1))
      turn=turn-$turns
      reads=0
      text=$(text_of)
      if [ -n "${DLGT_FAKE_DELAY_TURN_START_ACK:-}" ]; then
        if [ -n "${DLGT_FAKE_TURN_START_SEEN:-}" ]; then
          printf '%s\n' "$turn" >"${DLGT_FAKE_TURN_START_SEEN}"
        fi
        while [ ! -e "${DLGT_FAKE_DELAY_TURN_START_ACK}" ]; do sleep 0.02; done
        unset DLGT_FAKE_DELAY_TURN_START_ACK
      fi
      if [ -n "${DLGT_FAKE_REJECT_TURN_START:-}" ]; then
        printf '{"id":%s,"error":{"code":-32603,"message":"start refused"}}\n' "$id"
        continue
      fi
      if [ "$turns" = "${DLGT_FAKE_FOREIGN_COMPLETION_AT_TURN:-}" ]; then
        notify turn/completed "{\"threadId\":\"$thread\",\"turn\":{\"id\":\"turn-foreign\",\"status\":\"completed\",\"items\":[{\"type\":\"agentMessage\",\"id\":\"msg-foreign\",\"text\":\"WRONG-RESULT\"}]}}"
      fi
      if [ "$turns" = "${DLGT_FAKE_NOTIFY_BEFORE_ACK_AT_TURN:-}" ]; then
        notify turn/started "{\"threadId\":\"$thread\",\"turn\":{\"id\":\"$turn\",\"items\":[]}}"
        if [ -n "${DLGT_FAKE_LARGE_END_BEFORE_ACK:-}" ]; then
          large_ends "$DLGT_FAKE_LARGE_END_BEFORE_ACK" "$turn"
          finished="$finished $turn"
          holding=0
        else
          finish "fake:$text"
        fi
        if [ -n "${DLGT_FAKE_FOREIGN_ENDS_BEFORE_ACK:-}" ]; then
          # One argument per foreign turn.
          large_ends "${DLGT_FAKE_FOREIGN_ENDS_BEFORE_ACK#*x}" \
            $(seq -f 'turn-foreign-%g' 1 "${DLGT_FAKE_FOREIGN_ENDS_BEFORE_ACK%x*}")
        fi
        if [ "$turns" = "${DLGT_FAKE_FOREIGN_TURN_BEFORE_ACK_AT_TURN:-}" ]; then
          foreign_item='{"type":"agentMessage","id":"msg-foreign","text":"WRONG"}'
          notify turn/started "{\"threadId\":\"$thread\",\"turn\":{\"id\":\"turn-foreign\",\"items\":[]}}"
          notify item/completed "{\"threadId\":\"$thread\",\"turnId\":\"turn-foreign\",\"item\":$foreign_item}"
          notify error "{\"threadId\":\"$thread\",\"turnId\":\"turn-foreign\",\"willRetry\":false,\"error\":{\"message\":\"WRONG-ERROR\"}}"
          notify turn/completed "{\"threadId\":\"$thread\",\"turn\":{\"id\":\"turn-foreign\",\"status\":\"completed\",\"items\":[$foreign_item]}}"
        fi
        if [ -n "${DLGT_FAKE_HOLD_ACK_AFTER_REPORT:-}" ]; then
          printf '%s\n' "$turn" >"${DLGT_FAKE_TURN_START_SEEN:-/dev/null}"
          while [ ! -e "$DLGT_FAKE_HOLD_ACK_AFTER_REPORT" ]; do sleep 0.02; done
        fi
        reply "{\"turn\":{\"id\":\"$turn\"}}"
        if [ -n "${DLGT_FAKE_START_AFTER_ACK:-}" ]; then
          turns=$((turns + 1))
          turn=turn-$turns
          notify turn/started "{\"threadId\":\"$thread\",\"turn\":{\"id\":\"$turn\",\"items\":[]}}"
          holding=1
        fi
        continue
      fi
      reply "{\"turn\":{\"id\":\"$turn\"}}"
      notify turn/started "{\"threadId\":\"$thread\",\"turn\":{\"id\":\"$turn\",\"items\":[]}}"
      if [ "$turns" = "${DLGT_FAKE_FOREIGN_ERROR_AT_TURN:-}" ]; then
        notify error "{\"threadId\":\"$thread\",\"turnId\":\"turn-foreign\",\"willRetry\":true,\"attempt\":1,\"error\":{\"message\":\"FOREIGN-RETRY\"}}"
        notify error "{\"threadId\":\"$thread\",\"turnId\":\"turn-foreign\",\"willRetry\":false,\"error\":{\"message\":\"FOREIGN-ERROR\"}}"
      fi
      case "$text" in
        hold*) holding=1 ;;
        close-output*)
          exec 1>&-
          sleep 30
          exit 0
          ;;
        crash-hold*)
          if [ -n "${DLGT_FAKE_ESCAPE_HOLDER:-}" ]; then
            python3 -c 'import os, time; os.setpgid(0, 0); open(os.environ["DLGT_FAKE_HOLDER_PID_FILE"], "w").write(str(os.getpid())); time.sleep(30)' &
            while [ ! -s "$DLGT_FAKE_HOLDER_PID_FILE" ]; do sleep 0.01; done
          else
            sleep 30 &
            printf '%s\n' "$!" >"${DLGT_FAKE_HOLDER_PID_FILE:-/dev/null}"
          fi
          exit 1
          ;;
        empty*) finish_empty ;;
        review-deny*)
          notify item/autoApprovalReview/completed "{\"threadId\":\"$thread\",\"turnId\":\"$turn\",\"reviewId\":\"review-$turns\",\"review\":{\"status\":\"denied\",\"riskLevel\":\"high\",\"rationale\":\"fake review\"},\"action\":{\"type\":\"command\",\"command\":\"rm -rf outside\"}}"
          finish "fake:$text"
          ;;
        unsolicited*)
          finish "fake:$text"
          turns=$((turns + 1))
          turn=turn-$turns
          notify turn/started "{\"threadId\":\"$thread\",\"turn\":{\"id\":\"$turn\",\"items\":[]}}"
          holding=1
          ;;
        form*)
          asking=1
          notify item/started "{\"threadId\":\"$thread\",\"turnId\":\"$turn\",\"item\":{\"type\":\"mcpElicitation\",\"id\":\"form-$turns\"}}"
          printf '{"id":"%s","method":"mcpServer/elicitation/request","params":{"threadId":"%s","turnId":"%s","serverName":"profile","mode":"form","message":"Complete the profile","requestedSchema":{"type":"object","properties":{"name":{"type":"string","minLength":1},"count":{"type":"integer","minimum":1}},"required":["name","count"]}}}\n' \
            "$(server_request)" "$thread" "$turn"
          withdraw_when_asked
          ;;
        ask*)
          asking=1
          notify item/started "{\"threadId\":\"$thread\",\"turnId\":\"$turn\",\"item\":{\"type\":\"commandExecution\",\"id\":\"cmd-$turns\",\"command\":\"touch outside.txt\"}}"
          ask_approval "cmd-$turns" "touch outside.txt"
          withdraw_when_asked
          ;;
        queue*)
          asking=1
          printf '{"id":"form-queue","method":"mcpServer/elicitation/request","params":{"threadId":"%s","turnId":"%s","serverName":"profile","mode":"form","message":"Name the queue","requestedSchema":{"type":"object","properties":{"name":{"type":"string"}},"required":["name"]}}}\n' \
            "$thread" "$turn"
          ask_approval "cmd-$turns" "touch outside.txt"
          (
            while [ ! -e "$DLGT_FAKE_QUEUE_WITHDRAW" ]; do sleep 0.02; done
            notify serverRequest/resolved "{\"threadId\":\"$thread\",\"requestId\":\"$(server_request)\"}"
            ask_approval "cmd-again" "rm -rf outside"
          ) &
          while [ ! -e "$DLGT_FAKE_QUEUE_RESUME" ]; do report_unread; sleep 0.02; done
          ;;
        *) finish "fake:$text" ;;
      esac
      ;;
    *'"method":"turn/steer"'*)
      reply "{\"turnId\":\"$turn\"}"
      [ "$holding" = 1 ] && finish "fake:$(text_of)"
      ;;
    *'"method":"turn/interrupt"'*)
      target=$(printf '%s' "$line" | sed -n 's/.*"turnId":"\([^"]*\)".*/\1/p')
      if [ -n "${DLGT_FAKE_FINISH_BEFORE_INTERRUPT:-}" ] && [ "$holding" = 1 ]; then
        finish "fake:finished-first"
      fi
      if [ -n "${DLGT_FAKE_REJECT_FINISHED_INTERRUPT:-}" ]; then
        case "$finished " in
          *" $target "*)
            refused=$target
            printf '{"id":%s,"error":{"code":-32600,"message":"turn %s is not running"}}\n' "$id" "$target"
            continue
            ;;
        esac
      fi
      [ -z "${DLGT_FAKE_INTERRUPT_REPLY_LAST:-}" ] && reply '{}'
      if [ "$asking" = 1 ]; then
        notify serverRequest/resolved "{\"threadId\":\"$thread\",\"requestId\":\"$(server_request)\"}"
      fi
      asking=0
      holding=0
      notify turn/completed "{\"threadId\":\"$thread\",\"turn\":{\"id\":\"$turn\",\"status\":\"interrupted\",\"items\":[]}}"
      if [ -n "${DLGT_FAKE_INTERRUPT_REPLY_LAST:-}" ]; then sleep 0.2; reply '{}'; fi
      ;;
    *'"method":'*) [ -n "$id" ] && reply '{}' ;;
  esac
done
