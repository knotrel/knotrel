"""Random model of ADR 0053 decision 3 for one graph on N nodes.
Copy: epoch (stamp) or None, by (stamp's node), writes (tuple of ids), st in active|quarantined|deleting|moving."""
import random,sys
N=4
class C:
    def __init__(s,ep,by,w,st): s.ep,s.by,s.w,s.st=ep,by,w,st
def run(rng,steps):
    cat={'o':0,'e':1}; claim=0; cp={0:C(1,0,(),'active')}; up=set(range(N)); acked=(); nxt=1; pend=None
    # pend: committed move not yet claimed: (src,dst)
    for _ in range(steps):
        op=rng.choice(['w','w','w','crash','back','adopt','move','purge','settle'])
        n=rng.randrange(N)
        if op=='w' and claim is not None:
            c=cp[claim]; c.w+=(nxt,)
            if rng.random()<.8: acked=c.w          # else durable, answer lost
            nxt+=1
        elif op=='crash' and n in up:
            up.discard(n)
            if claim==n: claim=None                 # lease expired
        elif op=='back':
            up.add(n); c=cp.get(n)
            if c and c.st=='moving' and not(pend and pend[1]==n): 
                if rng.random()<.7: del cp[n]
                continue
            if not c or c.st!='active' or claim==n or c.by!=n or (pend and n in pend): continue
            if cat['o']==n and claim is None and cat['e'] in (c.ep,c.ep-1):
                c.ep=cat['e']+1
                if rng.random()<.6: cat['e']+=1; claim=n
            elif cat['o']!=n and cat['e']+1==c.ep: pass   # unfinished adoption: left to the operator
            elif cat['o']!=n or cat['e'] not in (c.ep,c.ep-1): c.st='quarantined'
        elif op=='adopt' and claim is None and not pend:
            o=cat['o']; src=cp.get(o)
            if o in up or n==o or n not in up or not src or src.st!='active': continue
            if src.by!=o or src.ep not in (cat['e'],cat['e']+1): continue
            c=cp[n]=C(cat['e']+1,n,src.w,'active')
            if rng.random()<.5: cat.update(o=n,e=cat['e']+1); claim=n
        elif op=='move' and claim is not None and claim in up and n!=claim and n in up and not pend and (n not in cp or cp[n].st=='moving'):
            s=claim; k=len(cp[s].w); r=rng.random()
            if r<.3: cp[n]=C(None,None,cp[s].w[:rng.randint(0,k)],'moving')       # aborted, copy left
            elif r<.4: cp[n]=C(None,None,cp[s].w,'moving')                         # complete, then aborted
            else:
                cp[n]=C(None,None,cp[s].w,'moving'); cat['o']=n; cp[s].st='quarantined'; claim=None; pend=(s,n)
        elif op=='settle' and pend and pend[1] in up:
            s,d=pend; c=cp[d]; r=rng.random()
            if c.st=='moving':
                if r<.7: c.st='active'                                            # installed, no stamp
            elif c.ep!=cat['e']+1: c.ep,c.by=cat['e']+1,d                         # stamped
            elif claim is None:
                cat['e']+=1; claim=d; pend=None
                if s in cp and rng.random()<.7:
                    if rng.random()<.5: cp[s].st='deleting'
                    else: del cp[s]
        elif op=='purge' and n in cp and cp[n].st=='quarantined' and not(pend and pend[0]==n):
            if rng.random()<.5: cp[n].st='deleting'
            else: del cp[n]
    return cp,acked
def choose(cp,rule):
    """node, or None when the operator must decide."""
    if rule=='epoch':
        l=[(c.ep or 0,n) for n,c in cp.items() if c.st!='moving']; m=max(l) if l else None
        return m and m[1]
    if rule=='position':
        l=[(len(c.w),n) for n,c in cp.items()]; return max(l)[1] if l else None
    top=max((c.ep or 0) for c in cp.values()) if cp else 0
    best=[n for n,c in cp.items() if (c.ep or 0)==top]
    if len(best)!=1: return None
    b=cp[best[0]]
    if b.st!='active' or b.ep is None or b.by!=best[0]: return None
    if any(len(c.w)>len(b.w) for c in cp.values()): return None
    return best[0]
T=int(sys.argv[1]); seed=int(sys.argv[2])
for rule in ('adr','epoch','position'):
    rng=random.Random(seed); bad=auto=0; ex=None; multi=0
    for i in range(T):
        cp,acked=run(rng,rng.randint(3,40)); b=choose(cp,rule); multi+=len(cp)>1
        if b is None: continue
        auto+=1
        if cp[b].w[:len(acked)]!=acked: bad+=1; ex=ex or (i,b,{n:vars(c) for n,c in cp.items()},acked)
    print(f"{rule:9} runs {T} several copies {multi} chosen alone {auto} ({auto/T:.0%}) lost acknowledged writes {bad}"); 
    if ex: print('   first:',str(ex)[:420])
