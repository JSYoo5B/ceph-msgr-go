found={}
for path in sorted(set(paths))[:8]:
    try:
        names=query(path,'messenger','dump')['messengers']
        if not isinstance(names,list) or len(names)>32:
            continue
        for name in names:
            if not isinstance(name,str) or not (name=='radosclient' or name.startswith('radosclient-')):
                continue
            value=query(path,'messenger','dump',name)['messenger']
            identity=value['my_name']
            if identity['type']=='client' and isinstance(identity['num'],int) and 0<identity['num']<2**63 and isinstance(value['nonce'],int) and value['nonce']>0:
                client='client.'+str(identity['num'])
                found[client]=dict(client=client,nonce=value['nonce'])
    except (ValueError,KeyError,TypeError):
        pass
print(json.dumps(dict(socket_candidates=len(paths),messengers=[found[key] for key in sorted(found)])))
