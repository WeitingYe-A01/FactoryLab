const {createHash,createHmac}=require('node:crypto'),{post}=require('./net')
const hash=x=>createHash('sha256').update(x).digest('hex')
const mac=(key,path,rows)=>createHmac('sha256',key).update(JSON.stringify([path,rows])).digest('hex')
const {RUN:run,KEY:key,N,MODE:mode,PKG:checksum}=process.env,n=Number(N)
const owner=[0,1,2,3,4,5,4,5],target=[0,4,4,4,5,4,5,0]
const label=['M','R','T','B','B','H','F','F','S','RC','TC','B']
const sn=x=>label[x%100]+String(Math.floor(x/100)).padStart(6,'0')+'-'+x%100
const rework=i=>n===100?i===5:(i-1)%1000>=40&&(i-1)%1000<44
const suspect=i=>n===100?i<=5:(i-1)%1000<44
const lot=i=>suspect(i)?'LOT-B20261201':'BR-'+Math.ceil(i/500)
const type=['MOTOR-T11','ROTOR','STATOR','BR-6001-A','BR-6002-A','HOUSING','CAP-F','CAP-R','SHAFT','CORE-R','CORE-T','BR-6001-A']
const slots=[[],[8,9],[10],[],[1,2,3,4,5,6,7],[],[11],[]]
const code=(i,k)=>k===3&&i%7===0?'BR-6001-B':type[k]
const materials=[[],[['MAG-001',8]],[['CU-001',350000],['INS-001',1]],[],[['SC-001',8]],[],[],[]]
const parent=k=>k===10?2:k>=8&&k<=9?1:0
const packSQL=`select p.slot,p.component,s.alternate,e.station,c.validTo,w.id as workOrder,b.version,m.name,m.revision,r.route,q.tolerance
 from workOrder w join product m on m.id=w.product join bom b on b.product=m.id and b.version=w.bom
 join position p on p.version=b.version join route r on r.id=w.route and r.enabled=1
 join equipment e on e.station=p.station and e.enabled=1 join calibration c on c.device=e.id and c.validTo>w.tick
 join specification q on q.component=p.component and q.active=1
 left join substitute s on s.slot=p.slot and w.tick between s.start and s.end
 where w.id='MO001' and w.active=1 order by p.slot`
function schema(d){
 d.exec(`CREATE TABLE workOrder(id TEXT PRIMARY KEY,product,bom,route,tick,active);
 CREATE TABLE product(id INTEGER PRIMARY KEY,name,revision);
 CREATE TABLE bom(product,version PRIMARY KEY);
 CREATE TABLE position(slot INTEGER PRIMARY KEY,component,version,station);
 CREATE TABLE route(id INTEGER PRIMARY KEY,route,enabled);
 CREATE TABLE equipment(id INTEGER PRIMARY KEY,station UNIQUE,enabled);
 CREATE TABLE calibration(device PRIMARY KEY,validTo);
 CREATE TABLE specification(component PRIMARY KEY,tolerance,active);
 CREATE TABLE substitute(slot,alternate,start,end);
 CREATE TABLE packages(digest PRIMARY KEY,body);
 INSERT INTO workOrder VALUES('MO001',1,12,7,20261216,1);
 INSERT INTO product VALUES(1,'MOTOR-T11',1);
 INSERT INTO bom VALUES(1,12);
 INSERT INTO route VALUES(7,'A/B/C>D>E>D>E',1);
 INSERT INTO substitute VALUES(3,'BR-6001-B',20260101,20270101),(3,'BR-6001-C',20250101,20251231);`)
 for(let i=1;i<=5;i++)d.exec('insert into equipment values('+i+','+i+',1);insert into calibration values('+i+',20271231)')
 for(let k=1;k<=10;k++){
 d.prepare('insert into position values(?,?,12,?)').run(k,type[k],k===10?2:k>=8?1:4)
 d.prepare('insert into specification values(?,10,1)').run(type[k])
 }
}
function usable(rule,part,g,version){
 if(!rule||rule.station!==g||![rule.component,rule.alternate].includes(part.code)||part.qc!=='OK'||part.owner!==g||part.version!==version||part.state!=='free'||part.frozen||!part.arrived)throw Error('part denied')
}
function conn(d){
 const cache=new Map()
 return sql=>{if(!cache.has(sql))cache.set(sql,d.prepare(sql));return cache.get(sql)}
}
async function send(g,path,rows){
 const sig=mac(key,path,rows)
 const a=await post(g,path,{run,rows,sig})
 if(a.status===409)throw Error(path+' '+a.error)
 return a.status===200&&a.sig===sig
}
function receive(path,b,reply){
 if(b.run!==run||!Array.isArray(b.rows)||b.sig!==mac(key,path.replace('POST ',''),b.rows)){reply(403,{});return false}
 return true
}
function manifest(i,s){
 const ids=s===1?[1,8,9]:s===2?[2,10]:s===3?[3,4,5,6,7,...(rework(i)?[11]:[])]:[0]
 return {i,s,v:s<4?2:s-1,ids:ids.map(k=>[100*i+k,code(i,k),k===3?lot(i):'STD']),pkg:checksum}
}
module.exports={hash,mac,run,key,n,mode,checksum,owner,target,sn,rework,suspect,lot,type,slots,code,materials,parent,packSQL,schema,usable,conn,send,receive,manifest}
