const net=require('node:net')
const words=(...values)=>{const b=Buffer.alloc(values.length*2);values.forEach((x,i)=>b.writeUInt16BE(x,i*2));return b}
const join=(...args)=>Buffer.concat(args)
const addr=i=>({host:'127.0.0.1',port:19620+i})
function packet(t,i,pdu){return join(words(t,0,pdu.length+1),Buffer.from([i]),pdu)}
function parse(s,cb){
 let buf=Buffer.alloc(0)
 s.on('data',data=>{
 buf=join(buf,data)
 while(buf.length>=7){
 const len=buf.readUInt16BE(4)+6
 if(len<8||len>260||buf.readUInt16BE(2)!==0)return s.destroy()
 if(buf.length<len)return
 const frame=buf.subarray(0,len);buf=buf.subarray(len)
 cb(frame.readUInt16BE(0),frame[6],frame.subarray(7))
 }
 })
}
let tid=0
function call(i,pdu){
 return new Promise((resolve,reject)=>{
 const id=tid=(tid+1)&65535
 const s=net.createConnection(addr(i),()=>s.write(packet(id,i,pdu)))
 s.on('error',reject).on('close',()=>reject(Error('closed')))
 s.setTimeout(350,()=>s.destroy(Error('timeout')))
 parse(s,(t,u,p)=>{
 if(t!==id||u!==i||p[0]!==pdu[0])reject(Error('exception '+p[1]))
 else resolve(p)
 s.destroy()
 })
 })
}
async function read(i,sn){
 const p=await call(i,join(Buffer.from([3]),words(sn*6,6)))
 if(p.length!==14||p[1]!==12)throw Error('invalid read')
 return {sn:p.readUInt16BE(2),stage:p.readUInt16BE(4),before:p.readUInt32BE(6),after:p.readUInt32BE(10)}
}
async function write(i,sn,before,target){
 const data=Buffer.alloc(12)
 data.writeUInt16BE(sn);data.writeUInt16BE(i,2);data.writeUInt32BE(before,4);data.writeUInt32BE(target,8)
 const ack=join(Buffer.from([16]),words(0,6))
 const p=await call(i,join(ack,Buffer.from([12]),data))
 if(!p.equals(ack))throw Error('invalid write response')
}
module.exports={addr,packet,parse,read,write}
