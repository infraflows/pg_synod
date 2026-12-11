#!/bin/sh
# Moves a virtual IP with the primary. Set it as synod.callback; it also works as a Patroni
# callback, which is called the same way: <script> <action> <role> <cluster>.
#
# The primary adds the address and announces it with gratuitous ARP; every other action or
# role (replica, demoted, on_stop) removes it, so a fenced or stopping primary lets it go
# before another member is promoted.
#
# Settings, from the environment or /etc/pg_synod/vip.env:
#   VIP        address with prefix length, e.g. 10.0.0.100/24
#   VIP_DEV    network interface, e.g. eth0
#   VIP_SUDO   how to get root for ip and arping; default "sudo -n", empty when already root
#
# With sudo, allow only these commands, e.g. in /etc/sudoers.d/pg_synod:
#   postgres ALL=(root) NOPASSWD: /usr/sbin/ip addr add *, /usr/sbin/ip addr del *, /usr/sbin/arping *
#
# arping is the iputils one (-U for unsolicited ARP).
set -u

if [ -r /etc/pg_synod/vip.env ]; then
    . /etc/pg_synod/vip.env
fi
VIP=${VIP:?set VIP, e.g. 10.0.0.100/24}
DEV=${VIP_DEV:?set VIP_DEV, e.g. eth0}
SUDO=${VIP_SUDO-sudo -n}
ADDRESS=${VIP%/*}
action=${1:?usage: $0 <action> <role> <cluster>}
role=${2:?usage: $0 <action> <role> <cluster>}

holds_vip() {
    ip -o addr show dev "$DEV" | grep -q " $ADDRESS/"
}

case "$action:$role" in
on_start:primary | on_role_change:primary)
    if ! holds_vip; then
        $SUDO ip addr add "$VIP" dev "$DEV" || exit 1
        echo "added $VIP on $DEV"
    fi
    # Switches and neighbours learn the address moved; a failure here is not fatal.
    $SUDO arping -q -U -c 3 -I "$DEV" "$ADDRESS" || echo "arping failed" >&2
    ;;
*)
    if holds_vip; then
        $SUDO ip addr del "$VIP" dev "$DEV" || exit 1
        echo "removed $VIP from $DEV"
    fi
    ;;
esac
