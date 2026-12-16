const {db,tx,serve,post}=require('./network'),{sign}=require('./model')
const [run,key,mode]=process.argv.slice(2),d=db(run+'/center')
d.exec(`create table if not exists history(id integer primary key,body text);
create table if not exists cases(parent integer primary key,sn integer,round integer,output integer,pass integer,action text,who text,reason text,until integer,sent integer default 0);
create index if not exists pending on cases(sent,action)`)
const hist=d.prepare('insert or ignore into history values(?,?)')
const open=d.prepare('insert or ignore into cases(parent,sn,round,output,pass) values(?,?,?,?,?)')
const approve=d.prepare('update cases set action=?,who=?,reason=?,until=? where parent=? and action is null')
const lookup=d.prepare('select * from cases where parent=?')
const mark=d.prepare('update cases set sent=1 where parent=?')
const pending=d.prepare('select parent,action,who,reason,until from cases where sent=0 and action is not null limit 150')
function decide(parent,action,who,reason){
 const j=lookup.get(parent)
 if(!j||!['rework','retest','scrap'].includes(action)||j.round>=2&&action!=='scrap'||!j.pass&&action==='retest'||![who,reason].every(x=>typeof x==='string'&&x.trim()&&x.length<=80))return false
 return approve.run(action,who.trim(),reason.trim(),Date.now()+3600000,parent).changes===1
}
async function forward(){
 const rows=pending.all()
 if(rows.length){
 const mac=sign(key,[run,'POST /review',rows])
 const a=await post(3,'/review',{run,rows,mac})
 if(a.status===200&&mac===a.mac)tx(d,()=>rows.forEach(x=>mark.run(x.parent)))
 if(a.status===409)throw Error('approval '+a.error)
 }
 setTimeout(forward,30)
}
serve(4,(path,b,reply)=>{
 if(b.run!==run)return reply(409,{})
 if(path==='POST /manual'&&mode==='manual')return reply(decide(b.parent,b.action,b.who,b.reason)?200:409,{})
 if(!['POST /sync','POST /cases'].includes(path)||b.mac!==sign(key,[run,path,b.rows]))return reply(403,{})
 tx(d,()=>{for(const x of b.rows){
 if(path==='POST /sync'){
 const body=JSON.stringify(x)
 if(!hist.run(x.id,body).changes&&d.prepare('select body from history where id=?').get(x.id).body!==body)throw Error('inconsistent duplicate')
 }else if(open.run(x.id,x.sn,x.round,x.output,x.pass).changes&&mode!=='manual'){
 const action=x.round>=2?'scrap':x.sn%10===3?'retest':'rework'
 if(!decide(x.id,action,'SIM-QA','自动实验规则'))throw Error('invalid policy')
 }
 }})
 reply(200,{mac:b.mac})
}).on('listening',()=>{process.send({ready:true});forward()})
process.on('disconnect',()=>process.exit())
