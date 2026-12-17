const {db,tx,fs}=require('./net'),{conn,n,run,hash}=require('./model'),assert=require('node:assert/strict'),redis=require('./redis')
const suspect='LOT-B20261201',dir=run+'/',open=name=>db(dir+name)
const hub=open('hub'),q=conn(hub),trace=require('./trace')(hub),count=sql=>q('select count(*) n from '+sql).get().n
const a={motors:n,rework:n===100?1:n/250,history:count('history'),inventory:count('inventory'),relations:count('relation'),active:count('relation where end is null'),early:0,late:0,devices:0}
function verify(){
 const r=a.rework
 a.received=count('inbox');a.applied=count('applied');a.dependencies=count('dep')
 assert.equal(a.received,a.history);assert.equal(a.applied,a.history)
 assert.equal(count("inbox where status!='COMPLETED'"),0)
 assert.equal(count('issue'),0);assert.equal(count('dep where ok=0'),0)
 assert.equal(a.dependencies,3*n)
 assert.equal(count('dep x join applied a on x.child=a.id join applied b on x.parent=b.id where a.stamp<b.stamp'),0)
 assert.equal(count("progress where entity like 'motor-%' and v in (2,4)"),n)
 assert.equal(a.history,n*5+r*2);assert.equal(a.inventory,n*11+r);assert.equal(a.active,n*10);assert.equal(a.relations,n*10+r)
 assert.equal(count('terminal'),n);assert.equal(count('replacement'),r)
 assert.equal(count('relation where end<start'),0)
 assert.equal(count('relation where cast(child/100 as int)!=cast(parent/100 as int) or parent%100!=case child%100 when 8 then 1 when 9 then 1 when 10 then 2 else 0 end'),0)
 assert.equal(count('relation where pos!=case child%100 when 11 then 3 else child%100 end'),0)
 assert.equal(count('relation where end is not null and child%100!=3'),0)
 assert.equal(count("inventory where id%100=3 and code='BR-6001-B'"),Math.floor(n/7))
 assert.equal(q('pragma integrity_check').get().integrity_check,'ok')
 for(let g=1;g<=5;g++){
 const name='g'+g,d=open(name)
 assert.equal(d.prepare('pragma integrity_check').get().integrity_check,'ok')
 d.close()
 hub.exec("attach 'data/"+dir+name+".db' as edge")
 const c=sql=>hub.prepare('select count(*) n from edge.'+sql).get().n
 assert.equal(c('outbound where ack!=1'),0)
 assert.equal(c('outbound o left join main.applied a on a.id=o.id where a.seq is not o.seq or a.g!='+g),0)
 assert.equal(c('job'),n+(g>=4?r:0))
 assert.equal(c('job j left join edge.event e on e.id=j.id left join main.history h on h.id=j.id left join edge.machine m on m.exec=j.id where j.state!=2 or e.sent!=1 or e.transit=1 or e.move=1 or h.body is null or e.body is not h.body or m.exec is null'),0)
 assert.equal(c('relation e left join main.relation h on h.child=e.child where e.parent is not h.parent or e.start is not h.start or e.end is not h.end or e.exec is not h.exec'),0)
 assert.equal(c("part where state in ('reserved','frozen','free')"),0)
 assert.equal(c('stock a where free!=0 or reserved!=0 or initial!=used or used!=(select sum(qty) from edge.consumption where lot=a.lot)'),0)
 if(g===4){assert.equal(c("part where state='quarantine'"),r);assert.equal(c("part where state='installed'"),10*n)}
 if(g===5)assert.equal(c("part where state='finished' and version in (3,5)"),n)
 a.early+=c('incoming where early=1 and used=1');a.late+=c('incoming where early=0 and used=1')
 hub.exec('detach edge')
 }
 assert.equal(a.early+a.late,4*n+2*r)
 const belt=open('belt')
 assert.equal(belt.prepare('select count(*) n from moves where delivered=1').get().n,4*n+2*r)
 assert.equal(belt.prepare('select count(*) n from orders where sent=1').get().n,n)
 if(n===100){
 const dev=open('devices')
 a.devices=dev.prepare('select count(*) n from applied where attempts=1').get().n
 assert.equal(a.devices,a.history*3)
 if(process.env.INJECT==='1')assert(fs.existsSync('data/'+dir+'crashed'))
 }
 const recalls=require('./recall')

 a.distribution=recalls.recall(hub,suspect,n===100000).totals
 if(n===100000)assert.deepEqual(a.distribution,{shipped:2500,warehouse:1000,wip:500,removed:400,unused:500,scrap:100})
 const hits=trace.recall(suspect)
 const expected=[]
 for(let i=1;i<=n;i++){
 if(n===100?i<=5:(i-1)%1000<44)expected.push([100*i+3,100*i,n===100?i===5:(i-1)%1000>=40])
 }
 assert.deepEqual(hits.map(x=>[x.id,x.parent,x.end!==null]),expected)
 a.recall={current:hits.length-r,removed:r}
 const sample=n===100?5:41
 const t=q('select start from relation where child=?').get(sample*100+3).start
 assert(trace.tree(sample,t).includes(sample*100+3));assert(!trace.tree(sample).includes(sample*100+3))
 assert.deepEqual(trace.reverse(108),[100,101])
 hub.exec('create unique index if not exists slot on relation(parent,pos) where end is null')
 const start=performance.now()
 hub.exec(`drop table if exists closure;create table closure(root,child,depth,primary key(root,child)) without rowid;
 with recursive c(root,child,depth) as (
 select parent,child,1 from relation where end is null
 union all select c.root,r.child,depth+1 from c join relation r on r.parent=+c.child where r.end is null and depth<10)
 insert into closure select * from c;
 create index reverse on closure(child,root)`)
 a.closureBuildMs=Math.round(performance.now()-start)
 assert.equal(count('closure'),13*n)
 assert.equal(count('closure where root%100=0 and root!=cast(child/100 as int)*100'),0)
 a.missing=0;a.duplicate=0
}
async function benchmark(){
 const k=Math.min(10000,n),ids=Array.from({length:k},(_,i)=>i+1)
 const time=async fn=>{const start=performance.now(),v=await fn();return [Math.round((performance.now()-start)*100)/100,v]}
 const [cte,rows]=await time(()=>ids.map(i=>trace.tree(i)))
 const [closure,b]=await time(()=>ids.map(i=>trace.closure(i)))
 assert.deepEqual(rows,b)
 const key='trace:'+run+':v12:'
 const [build]=await time(async()=>{for(let j=0;j<k;j+=100)await Promise.all(rows.slice(j,j+100).map((row,h)=>redis('SET',key+(j+h+1),JSON.stringify(row))))})
 const [cached,c]=await time(async()=>{const out=[];for(let j=0;j<k;j+=100)out.push(...await Promise.all(ids.slice(j,j+100).map(i=>redis('GET',key+i).then(JSON.parse))));return out})
 assert.deepEqual(rows,c)
 a.trace={samples:k,cteMs:cte,closureMs:closure,redisBuildMs:build,redisMs:cached,checksum:hash(JSON.stringify(rows))}
}
verify()
benchmark().then(()=>{fs.writeFileSync('data/'+dir+'audit.json',JSON.stringify(a,null,2));process.send(a,()=>process.exit())})
