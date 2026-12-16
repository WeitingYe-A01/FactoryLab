const {db,fs}=require('./common')
const file=process.argv[2]||fs.readdirSync('data').filter(f=>f.endsWith('.json')).sort((a,b)=>fs.statSync('data/'+b).mtimeMs-fs.statSync('data/'+a).mtimeMs)[0]
if(!file)throw Error('No completed run')
const {stats:s,ledger}=JSON.parse(fs.readFileSync('data/'+file))
const {open,pack,sample,judge}=require('./rules'),authority=open()
const expected=new Map(ledger.map(row=>[row[1],row]))
const center=db('center'), grants=center.prepare('SELECT * FROM grants ORDER BY lo').all()
const sns=new Set(),ids=new Set()
let duplicates=0,invalid=0,extra=0,rows=0,unconfirmed=0,missingAck=0,counts=[]
function check(d){if(d.prepare('pragma integrity_check').get().integrity_check!=='ok')invalid++}
check(center)
grants.forEach((g,i)=>{if(g.lo!==100000001+i*1000||g.hi!==g.lo+999)invalid++})
for(let i=1;i<=3;i++){
 const d=db('line'+i);check(d)
 const p=pack(authority,s.v,i),rules=JSON.parse(p.body).rules
 const ranges=d.prepare('SELECT * FROM ranges ORDER BY lo').all()
 let n=0
 for(const r of ranges){
 const g=grants.find(x=>x.token===r.token)
 if(!g||g.id!==i||g.lo!==r.lo||g.hi!==r.hi||r.cur<r.lo||r.cur>r.hi+1)invalid++
 r.n=0
 }
 for(const e of d.prepare('SELECT * FROM events').iterate()){
 if(ids.has(e.eid)||sns.has(e.sn))duplicates++
 ids.add(e.eid);sns.add(e.sn)
 const range=ranges.find(x=>x.lo<=e.sn&&e.sn<x.cur)
 if(!range)invalid++;else range.n++
 if(!e.eid.includes(s.run))continue
 n++;rows++
 const a=expected.get(e.eid)
 if(!a){extra++;continue}
 const k=Number(e.eid.split('-').at(-1)),input=sample(k),r=rules[input.point-1]
 if(i!==k%3+1||e.point!==input.point||e.reading!==input.reading||e.mode!==s.mode||e.v!==s.v||e.digest!==p.digest||e.decision!==judge(r,input.reading)||a[0]!==i||a[2]!==e.reading||a[3]!==e.sn||a[4]!==e.point||a[5]!==e.decision||a[6]!==e.decision||a[7]!==e.v||a[8]!==e.digest||e.part!==r.product||e.mo!==r.workOrder||e.feature!==r.label)invalid++
 if(a[3]===null)unconfirmed++
 expected.delete(e.eid)
 }
 for(const r of ranges)if(r.n!==r.cur-r.lo)invalid++
 counts.push(n);d.close()
}
for(const a of expected.values())if(a[3]!==null)missingAck++
console.log({s,counts,rows,grants:grants.length,globalRows:ids.size,duplicates,invalid,extra,unconfirmed,missing:expected.size,missingAck})
if(duplicates||invalid||extra||expected.size||unconfirmed||rows!==s.sent||rows!==s.ack)process.exitCode=1




