const {db,serve,tx,fs}=require('./net'),redis=require('./redis')
const {hash,run,n,mode,checksum,owner,target,rework,slots,code,materials,parent,packSQL,schema,usable,conn,send,receive,manifest}=require('./model')
const {cycle,claim,allocate}=require('./guards')
const g=+process.argv[2],name=run+'/g'+g,d=db(name),q=conn(d),small=n===100
const {device}=require('./plant')
let frozen=false,loss=false,pack,drop=false,hold=false,manual=process.env.MANUAL==='1'
let reads=0,queryMs=0,commitMs=0,transactions=0,maxLock=0,lat=[],replays=0
const atomic=fn=>{
 const t=performance.now();d.exec('begin immediate');const a=performance.now();maxLock=Math.max(maxLock,a-t)
 try{const v=fn();const seq=q('update witness set seq=seq+1 returning seq').get().seq;const b=performance.now();d.exec('commit');commitMs+=performance.now()-b;transactions++;process.send({seq});return v}
 catch(e){d.exec('rollback');throw e}
}
async function init(){
 if(!q("select 1 from sqlite_master where name='job'").get()){
 const body=await redis('GET','v7:'+run)
 if(!body||hash(body)!==checksum)throw Error('package missing')
 tx(d,()=>{
 schema(d)
 if(JSON.stringify(q(packSQL).all())!==body)throw Error('rules conflict')
 q('insert into packages values(?,?)').run(checksum,body)
 d.exec(`CREATE TABLE witness(seq integer); INSERT INTO witness values(0); CREATE TABLE job(id INTEGER PRIMARY KEY,i,s,state DEFAULT 0,t,approval);
 CREATE INDEX ready ON job(state,id);
 CREATE TABLE incoming(id INTEGER PRIMARY KEY,body,scan,early,used DEFAULT 0);
 CREATE TABLE part(id INTEGER PRIMARY KEY,code,owner,version,qc,state,frozen DEFAULT 0,arrived DEFAULT 1);
 CREATE TABLE relation(child INTEGER PRIMARY KEY,parent integer,pos,start,end,exec);
 ${cycle}
 CREATE UNIQUE INDEX positionOpen ON relation(parent,pos) WHERE end IS NULL;
 CREATE TABLE event(id INTEGER PRIMARY KEY,body,sent DEFAULT 0,transit,move);
 CREATE TABLE outbound(seq INTEGER PRIMARY KEY AUTOINCREMENT,id INTEGER UNIQUE,ack INTEGER DEFAULT 0);
 CREATE TRIGGER inject_gap AFTER INSERT ON outbound WHEN new.seq=12 AND ${g===1&&process.env.INJECT==='1'?1:0}=1 BEGIN UPDATE outbound SET ack=2 WHERE seq=new.seq; END;
 CREATE INDEX unsent ON outbound(seq) WHERE ack=0;
 CREATE TRIGGER enqueue AFTER INSERT ON event BEGIN INSERT INTO outbound(id) VALUES(new.id); END;
 CREATE INDEX sync ON event(sent,id);
 ALTER TABLE event ADD COLUMN due INTEGER; CREATE INDEX shipping ON event(transit,due);
 CREATE INDEX conveyor ON event(move,id);
 CREATE TABLE stock(lot PRIMARY KEY,initial,free,reserved DEFAULT 0,used DEFAULT 0);
 CREATE TABLE consumption(exec,lot,qty,primary key(exec,lot));
 CREATE TABLE audit(id INTEGER PRIMARY KEY,reason,stamp);
 CREATE TABLE snapshot(slot INTEGER PRIMARY KEY,body);
 CREATE TABLE machine(exec INTEGER PRIMARY KEY,body);
 CREATE TABLE quarantine(id INTEGER PRIMARY KEY,reason);
 CREATE TABLE work(i INTEGER PRIMARY KEY,mask DEFAULT 0);`)
 for(const x of JSON.parse(body))q('insert into snapshot values(?,?)').run(x.slot,JSON.stringify(x))
 for(const [lot,qty] of materials[g])q('insert into stock(lot,initial,free) values(?,?,?)').run(lot,n*qty,n*qty)
 })
 }
 const body=q('select body from packages where digest=?').get(checksum)?.body
 if(!body||hash(body)!==checksum||JSON.stringify(q(packSQL).all())!==body||JSON.stringify(q('select body from snapshot order by slot').all().map(x=>JSON.parse(x.body)))!==body)throw Error('bad package')
 require('./witness')(d,+process.env.FLOOR)
 pack=JSON.parse(body)
}
const job=(i,s)=>q('insert or ignore into job(id,i,s,t) values(?,?,?,?)').run(i*10+s,i,s,Date.now())
function input(x,scan){
 const {i,s}=x,id=i*10+s
 if(!Number.isInteger(i)||i<1||i>n||target[s]!==g||s>=5&&!rework(i)||JSON.stringify(x)!==JSON.stringify(manifest(i,s)))throw Error('wrong label or route')
 const r=q('select * from incoming where id=?').get(id)
 if(r?.used||r?.[scan?'scan':'body']){replays++;return}
 const body=JSON.stringify(x)
 if(!r){q('insert into incoming(id,body,scan,early) values(?,?,?,?)').run(id,scan?null:body,scan?1:0,+scan);return}
 q('update incoming set body=?,scan=1,used=1 where id=?').run(body,id)
 if(s<=3){
 for(const [k,c] of x.ids)q('insert into part(id,code,owner,version,qc,state) values(?,?,?,?,?,?)').run(k,c,g,2,'OK',[8,9,10].includes(k%100)?'installed':'free')
 const mask=q('insert into work values(?,?) on conflict(i) do update set mask=mask|excluded.mask returning mask').get(i,1<<(s-1)).mask
 if(mask===7)job(i,4)
 }else{
 const k=i*100
 if(s===4)q("insert into part(id,code,owner,version,qc,state) values(?,'MOTOR-T11',5,3,'OK','free')").run(k)
 else if(!q("update part set owner=?,version=?,state='free' where id=? and version=? and state in ('frozen','released')").run(g,x.v,k,x.v-2).changes)throw Error('old ownership')
 job(i,s+1)
 if(s===5&&manual)q('update job set state=3 where id=?').run(i*10+6)
 }
}
function reserve(j){
 const {i,s,id}=j,b=100*i
 if(s<=2)for(const k of slots[s])q("insert into part(id,code,owner,version,qc,state) values(?,?,?,1,'OK','free')").run(b+k,code(i,k),g)
 if(s>=5&&!q("update part set state='reserved' where id=? and owner=? and version=? and state='free' and frozen=0").run(b,g,s-2).changes)throw Error('motor ownership')
 const t=performance.now()
 const rules=mode==='A'&&slots[s].length?q(packSQL).all():pack
 if(mode==='A'&&slots[s].length)reads++
 for(const k of slots[s]){
 const pos=k===11?3:k,p=q('select * from part where id=?').get(b+k)
 const rule=mode==='B'?JSON.parse(q('select body from snapshot where slot=?').get(pos).body):rules[pos-1]
 reads+=mode==='B'?2:1
 usable(rule,p,g,g===4?2:1)
 if(!q(claim).run(b+k,g,g===4?2:1).changes)throw Error('occupied')
 }
 queryMs+=performance.now()-t
 for(const [lot,qty] of materials[s]){
 if(!q(allocate).run(qty,qty,lot,qty).changes)throw Error('shortage')
 }
 q('update job set state=1 where id=?').run(id)
}
function complete(j,values){
 const {i,s,id}=j,b=i*100,t=Date.now(),ng=s===5&&rework(i),route=target[s]&&(s!==5||ng)
 if(s===6){
 if(!q('update relation set end=? where child=? and end is null').run(t,b+3).changes)throw Error('not installed')
 q("update part set state='quarantine' where id=?").run(b+3)
 q("insert into quarantine values(?,'vibration')").run(b+3)
 }
 const links=[]
 for(const k of slots[s]){
 const a=[b+k,b+parent(k),k===11?3:k,t,id]
 if(!q("update part set state='installed' where id=? and state='reserved'").run(b+k).changes)throw Error('reservation')
 q('insert into relation(child,parent,pos,start,exec) values(?,?,?,?,?)').run(...a)
 links.push(a)
 }
 for(const [lot,qty] of materials[s]){
 q('update stock set used=used+?,reserved=reserved-? where lot=?').run(qty,qty,lot)
 q('insert into consumption values(?,?,?)').run(id,lot,qty)
 }
 if(s<=4){
 for(const [k,c] of manifest(i,s).ids)if(![8,9,10].includes(k%100))q("insert into part(id,code,owner,version,qc,state) values(?,?,?,?,'OK','frozen')").run(k,c,g,s===4?2:1)
 }else q('update part set state=? where id=?').run(route?'frozen':'finished',b)
 const body={id,i,s,t,links,values,materials:materials[s],result:ng?'NG':'OK',approval:j.approval||(ng&&!manual?'SIM-QA / 振动异常换件':null),parts:manifest(i,s).ids}
 q('insert into machine values(?,?)').run(id,JSON.stringify(values))
 q('insert into event(id,body,transit,move,due) values(?,?,?,?,?)').run(id,JSON.stringify(body),route?1:0,route?1:0,t+(i%2?160:0))
 q('update job set state=2 where id=?').run(id)
 q('insert into audit values(?,?,?)').run(id,s===6?'replace':body.result,t)
}
let running=true,syncStats=()=>({})
async function produce(){
 if(!running)return
 if(!hold&&require('./sender').diskOK()){
 const limit=small?1:mode==='C'?128:mode==='B'?16:1
 const list=q('select * from job where state=1 order by id limit ?').all(limit)
 if(!list.length){
 const filter=frozen&&g===4?" and (s!=4 or (i-1)%1000>=44)":""
 list.push(...q('select * from job where state=0'+filter+' order by id limit ?').all(limit))
 if(list.length)atomic(()=>list.forEach(reserve))
 }
 if(list.length){
 const t=performance.now()
 const output=small?await device(g,list[0]):null
 if(output?.unknown){atomic(()=>q('update job set state=4 where id=?').run(list[0].id))}
 else {if(process.env.INJECT==='1'&&g===4&&small&&list[0].i===1&&!fs.existsSync('data/'+run+'/crashed')){fs.writeFileSync('data/'+run+'/crashed','1');process.exit(77)}
 atomic(()=>{for(const j of list)complete(j,output||[j.i%31+10,j.i%17+15,j.s===5&&rework(j.i)?90:12])})}
 lat.push(performance.now()-t)
 if(lat.length>1000)lat.shift()
 return setImmediate(produce)
 }
 }
 setTimeout(produce,small?12:3)
}
async function flush(kind){
 if(!running)return
 const rows=kind==='transit'?q('select id,body from event where transit=1 and due<=? order by due limit 256').all(Date.now()):q('select id,body from event where '+kind+'=? order by id limit 256').all(1)
 if(rows.length){
 const data=rows.map(x=>JSON.parse(x.body))
 const ok=await send(kind==='move'?7:target[data[0].s],kind==='move'?'/move':'/take',data.map(x=>manifest(x.i,x.s)))
 if(ok)atomic(()=>{
 for(const x of data){
 q('update event set '+kind+'=? where id=?').run(2,x.id)
 if(kind==='transit')for(const [k] of x.parts)q("update part set state='released' where id=? and state='frozen' and version=?").run(k,x.s<=3?1:x.s-2)
 }
 })
 }
 setTimeout(()=>flush(kind),rows.length===256?3:small?24:10)
}
function stats(){
 const count=sql=>q('select count(*) n from '+sql).get().n
 const p=lat.slice().sort((a,b)=>a-b)
 process.send({g,link:syncStats(),frozen,hold,done:count('job where state=2'),ng:g===5?count('job where state=2 and s=5 and '+(small?'i=5':'(i-1)%1000 between 40 and 43')):0,pending:count('job where state=0'),active:count('job where state=1'),review:count('job where state=3'),unknown:count('job where state=4'),sync:count('event where sent=0'),shipping:count('event where transit=1')+count('event where move=1'),replays,reads,queryMs:Math.round(queryMs),transactions,commitMs:Math.round(commitMs),maxLock:+maxLock.toFixed(2),p95:p[Math.floor(p.length*.95)]||0,p99:p[Math.floor(p.length*.99)]||0,wal:fs.statSync('data/'+name+'.db-wal',{throwIfNoEntry:false})?.size||0})
}
init().then(()=>serve(g,(path,b,reply,res)=>{
 if(!receive(path,b,reply))return
 if(loss&&path==='POST /take'){loss=false;return res.destroy()}
 try{
 atomic(()=>{for(const x of b.rows){
 if(path==='POST /order'&&g<=3&&Number.isInteger(x)&&x>=1&&x<=n)job(x,g)
 else if(path==='POST /take'||path==='POST /scan')input(x,path.endsWith('scan'))
 else throw Error('invalid')
 }})
 if(drop&&path==='POST /take'){drop=false;return res.destroy()}
 reply(200,{sig:b.sig})
 }catch(e){reply(409,{error:e.message})}
}).on('listening',()=>{
 process.send({ready:true});syncStats=require('./sender').sync(g,q,atomic);produce();for(const k of ['transit','move'])flush(k)
 setInterval(stats,500)
}))
process.on('message',m=>{if(m.action==='approve'&&g===4&&manual&&m.i===5)atomic(()=>q('update job set state=0,approval=? where id=56 and state=3').run(m.reason))
 if(m==='freeze')frozen=true;if(m==='release')frozen=false;if(m==='loss')loss=true;
 if(m==='drop')drop=true;if(m==='pause')hold=true;if(m==='resume')hold=false})
process.on('disconnect',()=>process.exit())
