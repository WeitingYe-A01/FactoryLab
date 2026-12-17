const net=require('node:net')
let sock,buffer=Buffer.alloc(0),queue=[]
function redis(...args){
 if(!sock||sock.destroyed){
 const s=sock=net.createConnection({host:'127.0.0.1',port:19279})
 s.setNoDelay(true)
 const fail=()=>{if(sock!==s)return;sock=null;buffer=Buffer.alloc(0);s.destroy();queue.splice(0).forEach(x=>x.finish(Error('redis unavailable')))}
 s.on('error',fail).on('close',fail)
 s.on('data',data=>{
 if(sock!==s)return
 buffer=Buffer.concat([buffer,data])
 while(queue.length){
 const k=buffer.indexOf('\r\n')
 if(k<0)return
 const type=String.fromCharCode(buffer[0]),head=buffer.toString('utf8',1,k)
 let end=k+2,value=head
 if(type==='$'){
 const n=+head
 if(n===-1)value=null
 else{if(buffer.length<end+n+2)return;value=buffer.toString('utf8',end,end+n);end+=n+2}
 }else if(!['+',':','-'].includes(type))return fail()
 buffer=buffer.subarray(end)
 queue.shift().finish(type==='-'?Error(head):null,value)
 }
 })
 }
 const s=sock
 return new Promise((resolve,reject)=>{
 const timer=setTimeout(()=>s.destroy(Error('timeout')),2000)
 queue.push({finish:(e,x)=>{clearTimeout(timer);e?reject(e):resolve(x)}})
 s.write('*'+args.length+'\r\n'+args.map(String).map(a=>'$'+Buffer.byteLength(a)+'\r\n'+a+'\r\n').join(''))
 })
}
module.exports=redis
