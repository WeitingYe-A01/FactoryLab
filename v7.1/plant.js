const {db}=require('./net'),{run,rework}=require('./model'),{addr,parse,packet}=require('./modbus')
const {spawn}=require('node:child_process')
let input,lines
async function device(g,j){
 if(!input){
 input=spawn('pwsh.exe',['-NoProfile','-File','driver.ps1'],{windowsHide:true,stdio:['pipe','pipe','inherit']})
 lines=require('node:readline').createInterface({input:input.stdout})[Symbol.asyncIterator]()
 if((await lines.next()).value!=='READY')throw Error('driver startup')
 }
 input.stdin.write([g,j.id,12345000+(j.s===5&&rework(j.i)?90:12)].join(',')+'\n')
 const {value}=await lines.next()
 if(!value)throw Error('driver stopped')
 return value==='UNKNOWN'?{unknown:true}:value.split(',').map(Number)
}
module.exports={device}
if(require.main===module){
 const d=db(run+'/devices')
 d.exec('create table applied(device,exec,before,after,attempts,primary key(device,exec))')
 const get=d.prepare('select * from applied where device=? and exec=?')
 let ready=0,fail=false
 const speeds=[0,80,100,10,20,150,10,10,30,10,20,80,10,20,10,100]
 for(let i=1;i<=15;i++)require('node:net').createServer(s=>{
 s.on('error',()=>{})
 parse(s,(tid,unit,p)=>{
 const reply=b=>s.write(packet(tid,i,b))
 if(unit!==i||p.length<5||p.readUInt16BE(3)!==6)return s.destroy()
 if(p[0]===3){
 const r=get.get(i,p.readUInt16BE(1)/6),out=Buffer.alloc(14)
 out[0]=3;out[1]=12
 if(r){out.writeUInt16BE(r.exec,2);out.writeUInt16BE(i,4);out.writeUInt32BE(r.before,6);out.writeUInt32BE(r.after,10)}
 return reply(out)
 }
 if(p[0]!==16||p.length!==18||p.readUInt16BE(8)!==i)return s.destroy()
 const id=p.readUInt16BE(6),before=p.readUInt32BE(10)
 setTimeout(()=>{
 if(get.get(i,id))d.prepare('update applied set attempts=attempts+1 where device=? and exec=?').run(i,id)
 else d.prepare('insert into applied values(?,?,?,?,1)').run(i,id,before,i===15?before-12345000:100*i+id%31)
 if(fail||process.env.INJECT==="1"&&i===12&&id===14){fail=false;s.destroy();return}
 reply(p.subarray(0,5))
 },speeds[i]+id%13)
 })
 }).listen(addr(i),()=>{if(++ready===15)process.send({ready:true})})
 process.on('message',()=>fail=true)
 process.on('disconnect',()=>process.exit())
}
