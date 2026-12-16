const {createHmac}=require('node:crypto')
const id=(sn,round,op)=>(3*(sn-1)+round+1)*10+op
const raw=sn=>12345000+([0,31000,45000,20000][sn%10]??(sn*337%26500))
const sign=(key,data)=>createHmac('sha256',key).update(JSON.stringify(data)).digest('hex')
function init(d){
 d.exec(`
 CREATE TABLE route(op INTEGER,result TEXT,dest INTEGER,PRIMARY KEY(op,result));
 INSERT INTO route VALUES(1,'DONE',2),(2,'DONE',3),(3,'DONE',4),(4,'DONE',5),(5,'OK',6),(5,'NG',0),(6,'DONE',0);
 CREATE TABLE jobs(id INTEGER PRIMARY KEY,sn INTEGER,round INTEGER,op INTEGER,input INTEGER,parent INTEGER,state TEXT DEFAULT 'pending',output INTEGER,result TEXT,dest INTEGER,UNIQUE(sn,round,op));
 CREATE TABLE arrivals(id INTEGER PRIMARY KEY,sn INTEGER);
 CREATE TABLE messages(id INTEGER PRIMARY KEY,mac TEXT);
 CREATE TABLE decisions(parent INTEGER PRIMARY KEY,action TEXT,token TEXT UNIQUE);
 CREATE TABLE consumed(token TEXT PRIMARY KEY,id INTEGER UNIQUE);
 CREATE TABLE outbox(id INTEGER PRIMARY KEY,sn INTEGER,op INTEGER,round INTEGER,input INTEGER,output INTEGER,result TEXT,sent INTEGER DEFAULT 0);
 CREATE TABLE metrics(name TEXT PRIMARY KEY,n INTEGER);
 CREATE TABLE refusals(reason TEXT);
 CREATE INDEX pending ON jobs(state,id);
 `)
}
module.exports={id,raw,sign,init}
