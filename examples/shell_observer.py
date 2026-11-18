#!/usr/bin/env python3
"""Reference subscriber; focus token/PID arguments simulate compositor observations."""
import argparse,json,os,socket
p=argparse.ArgumentParser();p.add_argument('--socket',default=os.environ.get('ENZUI_ACTIVITY_SOCKET') or os.environ.get('XDG_RUNTIME_DIR','')+'/enzui-activity/service.sock');p.add_argument('--focused-pid',type=int);p.add_argument('--focused-window-token');p.add_argument('--disabled',action='store_true');a=p.parse_args()
with socket.socket(socket.AF_UNIX) as s:
    s.connect(a.socket);s.sendall(b'{"op":"subscribe","version":1}\n')
    for line in s.makefile('rb'):
        snapshot=json.loads(line)
        # Production focus observations require compositor-verified token-to-PID ownership.
        visible=[] if a.disabled else [j for j in snapshot['jobs'] if not (
            j['peer_pid']==a.focused_pid and (not a.focused_window_token or j['work']['window_token']==a.focused_window_token))]
        print(json.dumps(dict(generation=snapshot['generation'],revision=snapshot['revision'],visible_jobs=visible)),flush=True)
