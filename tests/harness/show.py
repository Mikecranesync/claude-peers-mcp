import json,sys
for f in sys.argv[1:]:
    d=json.load(open(f))['summary']; print('==',d['label'],'wall',d['wall_s'],json.dumps(d['total']))
    for k,v in d['by_scenario'].items(): print('  %-22s n=%-3d deliv=%-3d silent=%-3d dupExec=%-3d dupRaw=%-3d p50=%s max=%s'%(k,v['messages'],v['delivered'],v['silent_losses'],v['duplicate_exec'],v['duplicate_raw'],v['p50_ms'],v['max_ms']))
    for c in d['checks']: print('   ',c)
