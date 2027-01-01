import glob,json,os,subprocess
held=set()
for fd in glob.glob('/proc/1/fd/*'):
    try:
        held.add(os.readlink(fd))
    except FileNotFoundError:
        pass
paths=[]
for line in open('/proc/net/unix'):
    fields=line.split()
    if len(fields)==8 and 'socket:['+fields[6]+']' in held and fields[7].startswith('/var/run/ceph/') and fields[7].endswith('.asok'):
        paths.append(fields[7])
paths=sorted(set(paths))
def query(path,*args):
    result=subprocess.run(['ceph','--admin-daemon',path,*args],capture_output=True,timeout=3)
    if result.returncode or len(result.stdout)>4*1024*1024:
        raise ValueError('invalid local admin socket response')
    value=json.loads(result.stdout)
    return value.get('status',value) if isinstance(value,dict) else value
