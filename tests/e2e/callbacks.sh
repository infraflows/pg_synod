#!/usr/bin/env bash
# Callbacks moving a virtual IP: contrib/callbacks/vip.sh against a fake `ip` command that
# keeps one address list per member. The old primary lets the address go before the new one
# takes it; a crashed primary's copy goes when it restarts.
source "$(dirname "$0")/lib.sh"

mkdir -p "$WORK/shim" "$WORK/net"
cat >"$WORK/shim/ip" <<SHIM
#!/bin/sh
case "\$1 \$2" in
"-o addr") cat "$WORK/net/\$5" 2>/dev/null ;;
"addr add") echo "2: \$5    inet \$3 scope global" >>"$WORK/net/\$5" ;;
"addr del") grep -v " \$3 " "$WORK/net/\$5" >"$WORK/net/\$5.tmp"; mv "$WORK/net/\$5.tmp" "$WORK/net/\$5" ;;
esac
SHIM
printf '#!/bin/sh\nexit 0\n' >"$WORK/shim/arping"
cat >"$WORK/callback.sh" <<CALLBACK
#!/bin/sh
echo "\$SYNOD_NODE \$1 \$2" >>"$WORK/events"
PATH="$WORK/shim:\$PATH" VIP=10.0.0.100/24 VIP_DEV="eth-\$SYNOD_NODE" VIP_SUDO= exec "$E2E_ROOT/contrib/callbacks/vip.sh" "\$@"
CALLBACK
chmod +x "$WORK/shim/ip" "$WORK/shim/arping" "$WORK/callback.sh"
holders() { grep -l "10.0.0.100/" "$WORK"/net/eth-* 2>/dev/null | sed 's|.*/eth-||' | tr '\n' ' ' | sed 's/ $//'; }
line() { grep -n "^$1\$" "$WORK/events" | head -1 | cut -d: -f1; }

init_primary 1 "synod.callback = '$WORK/callback.sh'"
add_member 2
add_member 3
start_witness
start_supervisor
waitfor "the cluster is healthy" 60 healthy
waitfor "the VIP is on pg1 only" 10 '[ "$(holders)" = pg1 ]'

say "switchover to pg2"
: >"$WORK/events"
q 1 "SELECT synod.switchover(2)" >/dev/null
waitfor "the VIP is on pg2 only" 60 '[ "$(holders)" = pg2 ] && [ "$(primary_name)" = pg2 ]'
check "pg1 let it go before pg2 took it" \
    '[ "$(line "pg1 on_role_change demoted")" -lt "$(line "pg2 on_role_change primary")" ]'
waitfor "the cluster is healthy" 60 healthy

say "the administrator stops pg2"
: >"$WORK/events"
hold 2
stop_pg 2
expect_eq "on_stop released the VIP" "$(holders)" ""
waitfor "the new primary holds the VIP" 60 'p=$(primary_name); [ -n "$p" ] && [ "$p" != pg2 ] && [ "$(holders)" = "$p" ]'
release 2
waitfor "the cluster is healthy" 60 healthy

say "the primary's postgres is killed"
P=$(primary_name)
hold "${P#pg}"
stop_pg "${P#pg}" immediate
waitfor "another primary takes the VIP" 60 'q=$(primary_name); [ -n "$q" ] && [ "$q" != "$P" ] && holders | grep -qw "$q"'
release "${P#pg}"
waitfor "$P drops its stale copy when it restarts" 60 '[ "$(holders)" = "$(primary_name)" ]'
check "callback.log keeps the scripts' output" 'grep -q "removed 10.0.0.100/24" "$(datadir "${P#pg}")/pg_synod/callback.log"'
passed
