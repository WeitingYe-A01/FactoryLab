using System;
using System.Threading.Tasks;
using System.Threading.Channels;
using System.Collections.Generic;
using System.Linq;
using System.IO;
using System.Text;

public static partial class Gateway {
    static bool fast;
    static async Task Consume(int op){
        var reader=queues[op].Reader;
        while(await reader.WaitToReadAsync()){
            var batch=new List<int>();
            while(batch.Count<(fast?96:1)&&reader.TryRead(out int k))batch.Add(k);
            try{
                var rows=Sql($"SELECT j.id,j.sn,j.round,j.input,j.dest FROM runnable j WHERE j.id IN ({string.Join(",",batch)}) ORDER BY id");
                if(rows.Count==0)continue;
                var sql=new StringBuilder("BEGIN IMMEDIATE;");
                foreach(var row in rows){
                    int id=row[0],sn=row[1],round=row[2],input=row[3],next=row[4];
                    int cap=new[]{0,0,4000,8000,6000,0,0}[op];
                    int after=input+Math.Clamp(12345000-input,-cap,cap);
                    if(!fast){
                        try{after=await Execute(op,id/10,input);}
                        catch(Exception e) when(e is IOException||e is System.Net.Sockets.SocketException||e is OperationCanceledException){
                            Count("linkRetry");await Task.Delay(100);continue;
                        }
                    }
                    string outcome=op==5?(Math.Abs(after-12345000)>10000||(sn%10==3&&round==0)?"NG":"OK"):"DONE";
                    string state=op==6?"finished":op==5?"joining":next%2==0?"local":"sending";
                    sql.Append($@"UPDATE jobs SET state='{state}',result='{outcome}',output={after},dest={next} WHERE id={id} AND state='pending';
                    INSERT INTO outbox(id,sn,op,round,input,output,result) VALUES({id},{sn},{op},{round},{input},{after},'{outcome}');");
                    if(state=="local")sql.Append($"INSERT INTO jobs(id,sn,round,op,input,parent) VALUES({id+1},{sn},{round},{next},{after},{id});");
                }
                Sql(sql.Append("COMMIT;").ToString());
            }finally{lock(serial)foreach(int id in batch)scheduled.Remove(id);}
        }
    }
    public static async Task Live(string path,int gateway,bool accelerated){
        fast=accelerated;first=2*gateway-1;
        if(sqlite3_open(Utf(path),out handle)!=0)throw new Exception("open");
        Sql("PRAGMA busy_timeout=5000;PRAGMA journal_mode=WAL;PRAGMA synchronous=FULL;");
        for(int op=first;op<=first+1;op++)queues[op]=Channel.CreateBounded<int>(new BoundedChannelOptions(256){SingleReader=true});
        var a=Consume(first);var b=Consume(first+1);
        Console.WriteLine("READY");
        while(!a.IsCompleted&&!b.IsCompleted){
            for(int op=first;op<=first+1;op++){
                var rows=Sql($"SELECT id FROM runnable WHERE op={op} LIMIT 256");
                lock(serial)foreach(var r in rows)if(scheduled.Add(r[0])&&!queues[op].Writer.TryWrite(r[0]))scheduled.Remove(r[0]);
            }
            await Task.Delay(fast?6:20);
        }
        await (a.IsCompleted?a:b);
    }
}
