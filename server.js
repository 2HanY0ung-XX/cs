
// 도시 곡괭이 멀티플레이 서버: node server.js → http://localhost:3000
const http=require('http'),fs=require('fs'),path=require('path'),crypto=require('crypto');
const {WebSocketServer}=require('ws');
const PORT=process.env.PORT||3000,FILE=path.join(__dirname,'rooms.json'),NAME=/^[a-z][a-z0-9-]{1,15}$/;
let rooms={};try{rooms=JSON.parse(fs.readFileSync(FILE,'utf8'))}catch(e){}
const live={};let dirty=false;
const server=http.createServer((req,res)=>{
  if(req.url==='/'||req.url==='/index.html'){const f=[path.join(__dirname,'public','index.html'),path.join(__dirname,'index.html')].find(p=>fs.existsSync(p));
    if(!f){res.writeHead(500);return res.end('index.html not found')}res.writeHead(200,{'Content-Type':'text/html; charset=utf-8'});res.end(fs.readFileSync(f))}
  else if(req.url==='/health'){res.writeHead(200);res.end('ok')}
  else{res.writeHead(404);res.end('not found')}});
const wss=new WebSocketServer({server,maxPayload:4096});
const send=(ws,o)=>{if(ws.readyState===1)ws.send(JSON.stringify(o))};
const bcast=(room,o,except)=>{for(const p of room.players.values())if(p.ws!==except)send(p.ws,o)};
const num=v=>typeof v==='number'&&isFinite(v)?Math.round(v*100)/100:null;
wss.on('connection',ws=>{
  ws.id=crypto.randomBytes(4).toString('hex');ws.alive=true;ws.room=null;ws.msgs=0;ws.on('pong',()=>ws.alive=true);
  const rl=setInterval(()=>ws.msgs=0,1000);
  ws.on('message',raw=>{
    if(++ws.msgs>60)return;let m;try{m=JSON.parse(raw)}catch(e){return}if(!m||typeof m!=='object')return;
    if(!ws.room){
      if(m.t!=='create'&&m.t!=='join')return;
      const name=String(m.name||'');if(!NAME.test(name))return send(ws,{t:'err',m:'서버 이름이 올바르지 않아요.'});
      if(m.t==='create'){if(rooms[name])return send(ws,{t:'err',m:name+'.craft.io 는 이미 있는 서버예요.'});rooms[name]={edits:{},created:Date.now()};dirty=true}
      else if(!rooms[name])return send(ws,{t:'err',m:name+'.craft.io 서버를 찾을 수 없어요.'});
      const room=live[name]||(live[name]={name,players:new Map()});
      if(room.players.size>=20)return send(ws,{t:'err',m:'서버가 가득 찼어요. (최대 20명)'});
      const nick=String(m.nick||'Player').replace(/[\u0000-\u001f<>]/g,'').slice(0,12)||'Player';
      const me={ws,id:ws.id,n:nick,x:null,y:null,z:null,yaw:0,s:0};
      send(ws,{t:'ok',id:ws.id,edits:rooms[name].edits,players:[...room.players.values()].map(p=>({id:p.id,n:p.n,x:p.x,y:p.y,z:p.z,yaw:p.yaw,s:p.s}))});
      bcast(room,{t:'join',id:ws.id,n:nick});room.players.set(ws.id,me);ws.room=room;return}
    const room=ws.room,me=room.players.get(ws.id);if(!me)return;
    if(m.t==='pos'){const x=num(m.x),y=num(m.y),z=num(m.z),yaw=num(m.yaw),s=m.s?1:0;if(x===null||y===null||z===null||yaw===null)return;Object.assign(me,{x,y,z,yaw,s});bcast(room,{t:'pos',id:ws.id,x,y,z,yaw,s},ws)}
    else if(m.t==='block'){const k=m.k;if(!Number.isInteger(k)||m.v!==-1)return;const y=Math.floor(k/16384),x=k%128,z=Math.floor(k/128)%128;if(y<1||y>40||x>=64||z>=64)return;
      rooms[room.name].edits[k]=-1;dirty=true;bcast(room,{t:'block',k,v:-1},ws)}
    else if(m.t==='hit'){const to=room.players.get(String(m.to));const ms=Math.max(0,Math.min(6000,Math.floor(+m.ms||0)));if(to&&to.id!==ws.id&&ms>0)send(to.ws,{t:'hit',from:ws.id,ms})}
    else if(m.t==='give'){const to=room.players.get(String(m.to));const amt=Math.max(0,Math.min(1e7,Math.floor(+m.amt||0)));if(to&&to.id!==ws.id&&amt>0)send(to.ws,{t:'give',from:ws.id,amt})}});
  ws.on('close',()=>{clearInterval(rl);const room=ws.room;if(!room)return;room.players.delete(ws.id);bcast(room,{t:'leave',id:ws.id});
    if(!room.players.size){delete live[room.name];rooms[room.name].edits={};dirty=true}});
});
setInterval(()=>{for(const ws of wss.clients){if(!ws.alive)return ws.terminate();ws.alive=false;ws.ping()}},30000);
setInterval(()=>{if(dirty){dirty=false;fs.writeFile(FILE,JSON.stringify(rooms),()=>{})}},5000);
process.on('SIGINT',()=>{try{fs.writeFileSync(FILE,JSON.stringify(rooms))}catch(e){}process.exit()});
server.listen(PORT,()=>console.log('도시 곡괭이 서버 실행 중: http://localhost:'+PORT));
