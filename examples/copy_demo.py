#!/usr/bin/env python3
"""Synthetic progress only; does not copy files or change the desktop."""
import argparse, json, os, socket, time
p=argparse.ArgumentParser();p.add_argument('--socket',default=os.environ.get('ENZUI_ACTIVITY_SOCKET') or os.environ.get('XDG_RUNTIME_DIR','')+'/enzui-activity/service.sock');a=p.parse_args()
with socket.socket(socket.AF_UNIX) as s:
    s.connect(a.socket); replies=s.makefile('rb')
    def send(value):
        s.sendall(json.dumps(value).encode()+b'\n'); reply=json.loads(replies.readline())
        if reply['op']=='error':raise RuntimeError(reply['code'])
    send(dict(op='publish',version=1,app_id='io.github.enzui.Files'))
    for i in range(11):
        send(dict(op='upsert',work=dict(job='demo-copy',label='Copying files',detail='Demo transfer',state='running',progress=dict(done=i,total=10,unit='items'),eta_ms=(10-i)*1000,window_token=None)))
        time.sleep(1)
    send(dict(op='finish',job='demo-copy',outcome='succeeded'));time.sleep(4.2)
