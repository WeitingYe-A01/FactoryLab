const {db}=require('./common'),{addr,packet,parse}=require('./modbus')
const run=process.argv[2],i=+process.argv[3],d=db(run+'/device'+i)
d.exec('create table if not exists applied(sn integer primary key,before integer,target integer,after integer,attempts integer)')
const get=d.prepare('select * from applied where sn=?')
const server=require('node:net').createServer(s=>{
 s.on('error',()=>{})
 parse(s,(tid,unit,p)=>{
 const respond=pdu=>s.write(packet(tid,i,pdu))
 const error=n=>respond(Buffer.from([p[0]|128,n]))
 if(unit!==i||p.length<5)return error(3)
 const reg=p.readUInt16BE(1),qty=p.readUInt16BE(3)
 if(qty!==6)return error(3)
 if(p[0]===3&&p.length===5){
 if(reg%6||reg<6||reg>6000)return error(2)
 const r=get.get(reg/6),out=Buffer.alloc(14)
 out[0]=3;out[1]=12
 if(r){out.writeUInt16BE(r.sn,2);out.writeUInt16BE(i,4);out.writeUInt32BE(r.before,6);out.writeUInt32BE(r.after,10)}
 return respond(out)
 }
 if(p[0]!==16||reg!==0||p.length!==18||p[5]!==12)return error(1)
 const sn=p.readUInt16BE(6),stage=p.readUInt16BE(8),before=p.readUInt32BE(10),target=p.readUInt32BE(14)
 if(!sn||sn>1000||stage!==i||before<12000000||before>13000000||target<12000000||target>13000000)return error(3)
 const old=get.get(sn)
 if(old){
 if(old.before!==before||old.target!==target)return error(3)
 d.prepare('update applied set attempts=attempts+1 where sn=?').run(sn)
 }else{
 const limit=[0,0,4000,8000,6000,0,0][i],after=before+Math.max(-limit,Math.min(limit,target-before))
 d.prepare('insert into applied values(?,?,?,?,1)').run(sn,before,target,after)
 if(i===4&&[2,5].includes(sn)){
 process.send({fault:sn})
 if(sn===5)s.destroy()
 return
 }
 }
 respond(p.subarray(0,5))
 })
})
server.listen(addr(i),()=>process.send({ready:true}))
process.on('disconnect',()=>process.exit())
