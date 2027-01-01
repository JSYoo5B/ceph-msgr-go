peers=[]
for path in paths[:8]:
    try:
        names=query(path,'messenger','dump')['messengers']
        if not isinstance(names,list) or len(names)>32:
            continue
        for name in names:
            if not isinstance(name,str) or not (name=='radosclient' or name.startswith('radosclient-')):
                continue
            value=query(path,'messenger','dump',name)['messenger']
            identity=value['my_name']
            if identity['type']!='client' or not isinstance(identity['num'],int) or not 0<identity['num']<2**63:
                continue
            for entry in value.get('connections',[])[:256]:
                conn=entry['async_connection']
                peer=conn['peer']
                addrs=list(peer.get('addr',{}).get('addrvec',[]))+list(entry.get('addrvec',[]))
                nonces=sorted({a['nonce'] for a in addrs if isinstance(a,dict) and isinstance(a.get('nonce'),int) and a['nonce']>0})
                peers.append(dict(client='client.'+str(identity['num']),type=str(peer['type']),id=int(peer['id']),nonces=nonces,state=str(conn['state']),connected=bool(conn['status']['connected'])))
    except (ValueError,KeyError,TypeError,subprocess.TimeoutExpired):
        pass
print(json.dumps(dict(socket_candidates=len(paths),peers=peers)))
