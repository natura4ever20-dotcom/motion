#!/usr/bin/env python3
import json, os, re, shutil, subprocess, sys, urllib.parse, urllib.request

API = 'https://www.googleapis.com'

def env(name):
    v = os.environ.get(name, '').strip()
    if not v:
        sys.exit(f'Missing env/secret {name}')
    return v

def get_token():
    data = urllib.parse.urlencode({
        'client_id': env('GDRIVE_CLIENT_ID'),
        'client_secret': env('GDRIVE_CLIENT_SECRET'),
        'refresh_token': env('GDRIVE_REFRESH_TOKEN'),
        'grant_type': 'refresh_token',
    }).encode()
    with urllib.request.urlopen('https://oauth2.googleapis.com/token', data, timeout=60) as r:
        return json.load(r)['access_token']

TOKEN = get_token()

def call(method, url, data=None, headers=None, timeout=600):
    h = {'Authorization': 'Bearer ' + TOKEN}
    h.update(headers or {})
    return urllib.request.urlopen(urllib.request.Request(url, data=data, headers=h, method=method), timeout=timeout)

def download_id(file_id, dest):
    url = f'{API}/drive/v3/files/{file_id}?alt=media&supportsAllDrives=true'
    with call('GET', url) as r, open(dest, 'wb') as f:
        shutil.copyfileobj(r, f, 1 << 20)

def download_url(url, dest):
    m = re.search(r'[?&]id=([^&]+)', url) or re.search(r'/d/([^/]+)', url)
    if m and 'google' in url:
        return download_id(m.group(1), dest)
    with urllib.request.urlopen(url, timeout=600) as r, open(dest, 'wb') as f:
        shutil.copyfileobj(r, f, 1 << 20)

def find_in_folder(name, folder):
    safe = name.replace('\\', '\\\\').replace("'", "\\'")
    q = f"name = '{safe}' and '{folder}' in parents and trashed = false"
    url = f'{API}/drive/v3/files?' + urllib.parse.urlencode({
        'q': q, 'fields': 'files(id,name)', 'supportsAllDrives': 'true', 'includeItemsFromAllDrives': 'true'})
    with call('GET', url) as r:
        files = json.load(r).get('files', [])
    return files[0]['id'] if files else None

def upload(path, name, folder, mime='video/mp4'):
    size = os.path.getsize(path)
    existing = find_in_folder(name, folder)
    meta = {'name': name}
    if existing:
        method, url = 'PATCH', f'{API}/upload/drive/v3/files/{existing}?uploadType=resumable&supportsAllDrives=true'
    else:
        meta['parents'] = [folder]
        method, url = 'POST', f'{API}/upload/drive/v3/files?uploadType=resumable&supportsAllDrives=true'
    with call(method, url, json.dumps(meta).encode(), {
            'Content-Type': 'application/json; charset=UTF-8',
            'X-Upload-Content-Type': mime,
            'X-Upload-Content-Length': str(size)}) as r:
        session = r.headers['Location']
    with open(path, 'rb') as f:
        req = urllib.request.Request(session, data=f, method='PUT',
                                     headers={'Content-Length': str(size), 'Content-Type': mime})
        with urllib.request.urlopen(req, timeout=3600) as r:
            return json.load(r)['id']

def main():
    job_file_id = env('JOB_FILE_ID')
    folder = env('FOLDER_ID')
    work = os.path.abspath('_work')
    os.makedirs(work, exist_ok=True)
    job_path = os.path.join(work, '_job.json')
    download_id(job_file_id, job_path)
    with open(job_path, encoding='utf-8') as f:
        job = json.load(f)
    os.remove(job_path)
    files = job.get('files') or []
    script = job.get('script') or ''
    out = job.get('out') or 'out.mp4'
    upload_name = job.get('upload_name') or out
    if not script:
        sys.exit('Job has no script')
    print(f'Job {os.environ.get("JOB_ID")}: {len(files)} files -> {out} -> Drive as {upload_name}')
    for item in files:
        dest = os.path.join(work, item['name'])
        os.makedirs(os.path.dirname(dest), exist_ok=True)
        print('download', item['name'])
        download_url(item['url'], dest)
    script_path = os.path.join(work, 'job.sh')
    with open(script_path, 'w', encoding='utf-8') as f:
        f.write(script)
    subprocess.run(['bash', script_path], cwd=work, check=True)
    out_path = os.path.join(work, out)
    if not os.path.isfile(out_path) or os.path.getsize(out_path) == 0:
        sys.exit(f'Script finished but {out} was not produced')
    file_id = upload(out_path, upload_name, folder)
    print('uploaded', upload_name, file_id)
    try:
        call('DELETE', f'{API}/drive/v3/files/{job_file_id}?supportsAllDrives=true').close()
    except Exception as e:
        print('could not delete job file:', e)

if __name__ == '__main__':
    main()
