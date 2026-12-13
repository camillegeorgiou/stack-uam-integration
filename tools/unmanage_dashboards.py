#!/usr/bin/env python3
"""Make the Stack UAM dashboards editable again after a Fleet install or upgrade.

Fleet installs dashboards as managed (read-only). This script asks Fleet which dashboard ids it installed, in the
default space and in every additional space, exports them, and re-imports them with managed: false. It never creates
new copies: it only overwrites the objects Fleet itself tracks, so the next Fleet install finds and replaces them.

    KIBANA_URL=https://... KIBANA_AUTH='ApiKey ...' python3 tools/unmanage_dashboards.py

KIBANA_AUTH is the full Authorization header value ('ApiKey ...' or 'Basic ...').
"""
import json, os, ssl, sys, urllib.request

KB = os.environ.get('KIBANA_URL', 'https://127.0.0.1:5601').rstrip('/')
AUTH = os.environ.get('KIBANA_AUTH')
if not AUTH:
    sys.exit('set KIBANA_AUTH to the Authorization header value, e.g. "ApiKey <key>"')
ctx = ssl._create_unverified_context()


def call(method, path, body=None, ctype='application/json'):
    req = urllib.request.Request(KB + path, data=body, method=method,
                                 headers={'Authorization': AUTH, 'kbn-xsrf': 'x', 'Content-Type': ctype})
    with urllib.request.urlopen(req, context=ctx, timeout=120) as r:
        return r.read()


def unmanage(space, ids):
    prefix = '' if space == 'default' else f'/s/{space}'
    # Fleet's record can list ids that no longer exist in the space (or belong to another one); export rejects those.
    got = json.loads(call('POST', f'{prefix}/api/saved_objects/_bulk_get', json.dumps([{'type': 'dashboard', 'id': i} for i in ids]).encode()))
    ids = [o['id'] for o in got['saved_objects'] if 'error' not in o]
    if not ids:
        print(f'{space}: none of the dashboards Fleet lists exist here')
        return
    exp = call('POST', f'{prefix}/api/saved_objects/_export',
               json.dumps({'objects': [{'type': 'dashboard', 'id': i} for i in ids], 'includeReferencesDeep': False, 'excludeExportDetails': True}).encode())
    objs = []
    for line in exp.decode().splitlines():
        if line.strip():
            o = json.loads(line)
            if o.get('type') == 'dashboard':
                o['managed'] = False
                objs.append(json.dumps(o))
    if not objs:
        print(f'{space}: nothing to do (Fleet lists {len(ids)} dashboards, none found)')
        return
    body = '\n'.join(objs).encode(); b = b'----stackuam'
    mp = (b'--' + b + b'\r\nContent-Disposition: form-data; name="file"; filename="d.ndjson"\r\nContent-Type: application/ndjson\r\n\r\n'
          + body + b'\r\n--' + b + b'--\r\n')
    r = json.loads(call('POST', f'{prefix}/api/saved_objects/_import?overwrite=true', mp, 'multipart/form-data; boundary=' + b.decode()))
    print(f'{space}: {r.get("successCount", 0)} dashboards editable' + (f', errors: {r["errors"]}' if r.get('errors') else ''))


info = json.loads(call('GET', '/api/fleet/epm/packages/stack_uam'))['item'].get('installationInfo') or {}
spaces = {'default': [a['id'] for a in info.get('installed_kibana', []) if a['type'] == 'dashboard']}
for space, assets in (info.get('additional_spaces_installed_kibana') or {}).items():
    ids = [a['id'] for a in assets if a['type'] == 'dashboard']
    if space == 'default':
        spaces['default'] = sorted(set(spaces['default']) | set(ids))
    else:
        spaces[space] = ids
for space, ids in spaces.items():
    if ids:
        unmanage(space, ids)
