// Independent crash matrix. The actuator and receiver are durable simulators.
const {fork}=require('node:child_process'),{once}=require('node:events'),assert=require('node:assert/strict')
const {db,fs,tx}=require('./net'),{claim}=require('./guards')
async function matrix(){
 const dir=crypto.randomUUID();fs.mkdirSync('data/'+dir)
 const results=[]
 for(let cut=1;cut<=9;cut++){
 const path=dir+'/phase'+cut
 const d=db(path),device=db(path+'-device'),hub=db(path+'-center')
 d.exec(`create table part(id integer primary key,owner,version,qc,state,frozen,arrived);
 insert into part values(103,4,2,'OK','free',0,1);
 create table relation(child integer primary key,parent);
 create table outbox(id integer primary key,sent default 0);
 create table acks(id integer primary key);`)
 device.exec('create table actions(exec integer primary key,writes)')
 hub.exec('create table history(id integer primary key)')
 const w=fork('recovery.js',[path,cut])
 const [mark]=await once(w,'message')
 assert.equal(mark,cut)
 const done=once(w,'exit');w.kill('SIGKILL');await done
 const resume=fork('recovery.js',[path,0,cut===9?'legacy':'normal'])
 assert.equal((await once(resume,'exit'))[0],0)
 const state=d.prepare('select state from part').get().state
 assert.equal(state,cut===9?'unknown':'installed')
 assert.equal(device.prepare('select writes from actions').get().writes,1)
 for(const [source,sql] of [[hub,'history'],[d,'relation'],[d,'acks'],[d,'outbox where sent=1']])assert.equal(source.prepare('select count(*) n from '+sql).get().n,cut===9?0:1)
 results.push({cut,state,writes:1});d.close();device.close();hub.close()
 }
 fs.writeFileSync('recovery-results.json',JSON.stringify(results,null,2)+'\n')
 console.log(results)
}
async function worker(path,cut,legacy){
 const d=db(path),act=db(path+'-device'),hub=db(path+'-center')
 const stop=async k=>{if(k===cut){process.send(k);await new Promise(()=>setInterval(()=>{},1000))}}
 const part=d.prepare('select state from part').get()
 await stop(1)
 if(part.state==='free')tx(d,()=>assert.equal(d.prepare(claim).run(103,4,2).changes,1))
 await stop(2)
 if(part.state!=='installed'){
 if(legacy&&part.state==='reserved'){d.exec("update part set state='unknown'");return}
 await stop(3)
 if(!act.prepare('select * from actions where exec=14').get())act.exec('insert into actions values(14,1) on conflict(exec) do update set writes=writes+1')
 await stop(4);await stop(9)
 d.exec("begin immediate;insert into relation values(103,100);update part set state='installed';")
 await stop(5)
 d.exec('insert into outbox(id) values(14);commit')
 }
 await stop(6)
 d.exec('insert or ignore into acks values(14)')
 await stop(7)
 if(d.prepare('select * from outbox where sent=0').get()){
 hub.exec('insert or ignore into history values(14)')
 await stop(8)
 d.exec('update outbox set sent=1')
 }
}
if(process.argv[2])worker(process.argv[2],+process.argv[3],process.argv[4]==='legacy')
else matrix()
