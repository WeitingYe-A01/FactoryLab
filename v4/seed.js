const {db,tx}=require('./common'),{sql,query,hash,judge}=require('./rules')
const d=db('business')
const schema={
factories:'code text,city text,timezone text,enabled int',
lines:'factory int,code text,capacity int,enabled int',
stations:'line int,seq int,code text,zone text,unique(line,seq)',
assets:'station int unique,serial text,model text,enabled int',
calibrations:'asset int,certificate text,bias int,validFrom int,validTo int,passed int,unique(asset,validFrom)',
products:'code text,family text,customer text,lifeMonths int',
revisions:'product int,rev text,state text,changeNo text',
configs:'revision int,variant text,voltage int,finish text',
orders:'code text,line int,config int,lot text,quantity int,state text,startDay int,endDay int',
parts:'code text,grade text,active int,material text',
bom:'config int,part int,qty int,scrapRate real',
substitutes:'bomId int,part int,expires int,unique(bomId,part)',
inventories:'part int unique,supplier int,stock int,days int,approved int',
suppliers:'code text,qualified int,region text,rating int',
routes:'config int unique,code text,active int,revision text',
steps:'route int,seq int,operation text,takt int,unique(route,seq)',
assembly:'step int,position int,bom int,torque real,tool text,unique(step,position)',
drawings:'revision int unique,number text,rev text,approved int',
points:'drawing int,seq int,label text,method text,precisionDigits int,unit int,step int,position int,unique(drawing,seq)',
units:'symbol text,scale int,dimension text',
specs:'point int,rev text,lowerLimit int,upperLimit int,nominal int,validFrom int,validTo int,approved int',
scopes:'spec int,line int,variant text,priority int'}
if(!d.prepare("select 1 from sqlite_master where name='releases'").get())tx(d,()=>{
 const insert={}
 for(const [name,cols] of Object.entries(schema)){
 d.exec('create table '+name+'(id integer primary key,'+cols+')')
 const n=d.prepare('pragma table_info('+name+')').all().length
 insert[name]=d.prepare('insert into '+name+' values('+Array(n).fill('?').join(',')+')')
 }
 const add=(t,...args)=>insert[t].run(...args)
 d.exec(`create index spec_time on specs(point,validFrom,validTo);
 create index scope_line on scopes(spec,line,priority);
 create index order_history on orders(line,state,startDay);
 create table releases(version int,line int,state text,digest text,body text,publishedAt text,primary key(version,line));
 create trigger immutable before update on releases begin select raise(abort,'immutable'); end;
 create trigger retained before delete on releases begin select raise(abort,'immutable'); end;`)
 for(let f=1;f<=4;f++)add('factories',f,'F'+f,'City'+f,'Asia/Shanghai',1)
 for(let l=1;l<=24;l++){
 add('lines',l,Math.ceil(l/6),'L'+l,8000+l*50,1)
 for(let s=1;s<=8;s++){
 const a=(l-1)*8+s
 add('stations',a,l,s,'S'+a,'Z'+Math.ceil(s/2))
 add('assets',a,a,'EQ'+a,'Gauge-'+s,1)
 for(let j=0;j<4;j++)add('calibrations',null,a,'CAL-'+a+'-'+j,a%101-50,(2023+j)*10000+101,(2024+j)*10000+101,1)
 }}
 for(let j=1;j<=12000;j++)add('orders',j,'MO'+String(j).padStart(3,'0'),(j-1)%24+1,j<=3?1:1+j%240,'LOT'+j,500+j%800,j<=3?'online':'closed',j<=3?20261201:20250101,j<=3?20270101:20251231)
 add('units',1,'mm',1000000,'length')
 for(let j=1;j<=60;j++)add('suppliers',j,'SUP'+j,1,'R'+j%5,80+j%20)
 for(let j=1;j<=18000;j++){
 add('parts',j,'P'+j,'G'+j%4,1,['Cu','Al','Fe'][j%3])
 add('inventories',j,j,1+j%60,100+j%1300,1+j%15,1)
 }
 for(let j=1;j<=60;j++)add('products',j,'T'+(j+10),'Series'+j%4,'C'+j%9,24)
 for(let r=1;r<=120;r++){
 add('revisions',r,Math.ceil(r/2),r%2?'A':'B','released','EC'+r)
 add('drawings',r,r,'DWG'+r,'R'+r,1)
 for(let p=1;p<=48;p++){
 const m=(r-1)*48+p,n=12345000+p*100
 add('points',m,r,p,p===1?'FAI1 SPC A':'FAI'+p+' SPC A','CMM',6,1,Math.ceil(p/6),1+(p-1)%6)
 for(let j=0;j<5;j++){
 const sp=(m-1)*5+j+1,tol=[9500,8500,7500,5500,6500][j]
 add('specs',sp,m,'V'+j,n-tol,n+tol,n,[20240101,20260101,20261201,20261216,20261201][j],[20260101,20280101,20261216,20280101,20280101][j],1)
 add('scopes',sp,sp,j===4?3:null,j>=2?'STD':null,[1,2,5,5,9][j])
 }
 }}
 for(let j=1;j<=240;j++){
 add('configs',j,Math.ceil(j/2),j%2?'STD':'PRO',24,j%2?'matte':'gloss')
 add('routes',j,j,'RT'+j,1,'R1')
 for(let s=1;s<=8;s++){
 const st=(j-1)*8+s
 add('steps',st,j,s,'OP'+s,10+s)
 for(let p=1;p<=6;p++){
 const b=(st-1)*6+p
 add('bom',b,j,b,p,0.01)
 add('assembly',b,st,p,b,p*0.5,'Tool'+s)
 for(let a=1;a<=3;a++)add('substitutes',null,b,12001+(b*3+a)%6000,20280101)
 }
 }}
 d.exec('ANALYZE')
 const stmt=d.prepare(sql)
 for(const v of [1,2])for(const i of [1,2,3]){
 const rules=Array.from({length:48},(_,p)=>query(stmt,v,i,p+1))
 rules.forEach(r=>judge(r,'12.345000'))
 const body=JSON.stringify({v,i,rules})
 d.prepare("insert into releases values(?,?,'published',?,?,datetime('now'))").run(v,i,hash(body),body)
 }
})
console.log(d.prepare('select version,line,length(body) bytes from releases').all())
const st=d.prepare(sql);console.time('1000 queries');for(let j=0;j<1000;j++)query(st,1,1,j%48+1);console.timeEnd('1000 queries')
