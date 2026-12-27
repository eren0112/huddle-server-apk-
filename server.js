'use strict';
const http = require('node:http');
const crypto = require('node:crypto');
const express = require('express');
const { WebSocketServer, WebSocket } = require('ws');
const PORT = Number(process.env.PORT || 8080);
const APP_ID = 'huddle';
const MAX_PAYLOAD = 32 * 1024;
const MAX_CLIENTS_PER_ROOM = 30;
const MAX_MESSAGES_PER_10_SECONDS = 80;
const ALLOWED_EVENTS = new Set(['chat_message','browser_nav','browser_scroll','browser_mode','control_change','reaction','webrtc_signal']);
const rooms = new Map();
const app = express();
app.disable('x-powered-by');
app.get('/health', (_req,res) => res.status(200).json({ok:true,service:'huddle-relay',version:3}));
const server = http.createServer(app);
const wss = new WebSocketServer({noServer:true,maxPayload:MAX_PAYLOAD,perMessageDeflate:false});
function reject(socket,status,message) {
  if(socket.destroyed)return;
  socket.write(`HTTP/1.1 ${status} ${message}\r\nConnection: close\r\n\r\n`);
  socket.destroy();
}
// No Firebase dependency. The token is decoded only for UID routing, not verified.
// Anyone who knows a six-character room code can join; do not use for private rooms.
function getClientId(req) {
  const auth=req.headers.authorization||'';
  const token=auth.startsWith('Bearer ')?auth.slice(7):'';
  try {
    const part=token.split('.')[1];
    if(part) {
      const claims=JSON.parse(Buffer.from(part,'base64url').toString('utf8'));
      if(typeof claims.user_id==='string'&&claims.user_id.length<=128)return claims.user_id;
      if(typeof claims.sub==='string'&&claims.sub.length<=128)return claims.sub;
    }
  } catch {}
  return crypto.randomUUID();
}
server.on('upgrade',(req,socket,head)=>{
  try {
    const url=new URL(req.url,'http://localhost');
    if(url.pathname==='/v3/socket')return upgraded(req,socket,head);
    if(url.searchParams.get('app')!==APP_ID)return reject(socket,400,'Bad Request');
    const channel=decodeURIComponent(url.pathname.slice(1));
    const match=/^huddle:v1:room:([A-Z0-9]{6})$/.exec(channel);
    if(!match)return reject(socket,404,'Not Found');
    const current=rooms.get(channel);
    if(current&&current.size>=MAX_CLIENTS_PER_ROOM)return reject(socket,429,'Too Many Connections');
    wss.handleUpgrade(req,socket,head,ws=>{
      ws.huddleUid=getClientId(req); ws.huddleChannel=channel; ws.huddleRoomCode=match[1];
      ws.messageWindowStart=Date.now(); ws.messageCount=0;
      if(!rooms.has(channel))rooms.set(channel,new Set());
      rooms.get(channel).add(ws);
      ws.on('message',raw=>onMessage(ws,raw));
      ws.on('close',()=>removeClient(ws)); ws.on('error',()=>removeClient(ws));
      ws.send(JSON.stringify({app:APP_ID,type:'ready'}));
    });
  } catch { reject(socket,400,'Bad Request'); }
});
function removeClient(ws) {
  const set=rooms.get(ws.huddleChannel); if(!set)return;
  set.delete(ws); if(set.size===0)rooms.delete(ws.huddleChannel);
}
function onMessage(ws,raw) {
  const now=Date.now();
  if(now-ws.messageWindowStart>=10000){ws.messageWindowStart=now;ws.messageCount=0;}
  if(++ws.messageCount>MAX_MESSAGES_PER_10_SECONDS){ws.close(1008,'Rate limit exceeded');return;}
  let msg; try{msg=JSON.parse(raw.toString());}catch{return;}
  if(!msg||msg.app!==APP_ID)return;
  if(msg.type==='ping'){if(ws.readyState===WebSocket.OPEN)ws.send(JSON.stringify({app:APP_ID,type:'pong'}));return;}
  if(msg.channel!==ws.huddleChannel||!ALLOWED_EVENTS.has(msg.event))return;
  if(!msg.payload||typeof msg.payload!=='object'||Array.isArray(msg.payload))return;
  const payload={...msg.payload,senderId:ws.huddleUid};
  if(msg.event==='chat_message'){
    if(payload.roomCode!==ws.huddleRoomCode||typeof payload.text!=='string'||!payload.text.trim())return;
    payload.text=payload.text.slice(0,500); payload.senderName=String(payload.senderName||'Member').slice(0,40);
    payload.senderAvatar=String(payload.senderAvatar||'').slice(0,1000);
  }
  if(msg.event==='browser_nav'){
    if(typeof payload.url!=='string'||!/^https?:\/\//i.test(payload.url))return;
    payload.url=payload.url.slice(0,1000); payload.title=String(payload.title||'').slice(0,160);
  }
  if(msg.event==='browser_scroll'){
    payload.scrollRatio=Math.max(0,Math.min(1,Number(payload.scrollRatio)||0));
    payload.scrollY=Math.max(0,Math.min(10000000,Number(payload.scrollY)||0));
  }
  if(msg.event==='webrtc_signal'){
    if(typeof payload.targetUid!=='string'||payload.targetUid.length>128)return;
    if(typeof payload.payload!=='string'||payload.payload.length>16000)return;
    if(!['offer','answer','ice','leave'].includes(payload.signalType))return;
  }
  const outgoing=JSON.stringify({app:APP_ID,channel:ws.huddleChannel,senderId:ws.huddleUid,event:msg.event,payload});
  for(const peer of rooms.get(ws.huddleChannel)||[])if(peer!==ws&&peer.readyState===WebSocket.OPEN)peer.send(outgoing);
}
// Username rooms. Device secrets travel only in Authorization over TLS.
// All rooms and history are in memory, scoped to this service instance.
const live = new Map(), budgets = new Map();
const peers = new WebSocketServer({noServer:true,maxPayload:512*1024,perMessageDeflate:false});
const limit=(s,n)=>typeof s==='string'?s.slice(0,n):'';
function device(req){
  const match=/^Bearer ([a-f0-9]{64})$/.exec(req.headers.authorization||'');
  return match?'u'+crypto.createHash('sha256').update(match[1]).digest('hex').slice(0,32):'';
}
function throttle(key,n){
  const now=Date.now();let b=budgets.get(key);
  if(!b||now>b.until){b={until:now+60000,n:0};budgets.set(key,b);}
  return ++b.n>n;
}
function code(){
  const alphabet='ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let s;do{s=Array.from({length:6},()=>alphabet[crypto.randomInt(alphabet.length)]).join('');}while(live.has(s));
  return s;
}
function state(r){
  const {id,hostId,roomName,status,controllerId,activeMode,currentUrl,pageTitle,navSeq,scrollSeq,scrollY,scrollRatio,screenShareActive,screenShareFrameId,createdAt}=r;
  return {id,hostId,roomName,status,controllerId,activeMode,currentUrl,pageTitle,navSeq,scrollSeq,scrollY,scrollRatio,screenShareActive,screenShareFrameId,createdAt,
    members:Array.from(r.members,([uid,m])=>({uid,name:m.name,avatar:m.avatar}))};
}
function tx(ws,data){
  if(ws.readyState!==WebSocket.OPEN)return;
  if(ws.bufferedAmount>2*1024*1024){ws.terminate();return;}
  ws.send(data);
}
function cast(r,event,payload,except,target){
  const data=JSON.stringify({topic:'realtime:room:'+r.id,event:'broadcast',payload:{type:'broadcast',event,payload:{...payload,app:'huddle'}}});
  for(const [uid,m] of r.members)if(m.ws&&m.ws!==except&&(!target||uid===target))tx(m.ws,data);
}
function present(r){
  cast(r,'room_state',state(r));
  const data=JSON.stringify({topic:'realtime:room:'+r.id,event:'presence_state',payload:Object.fromEntries([...r.members.keys()].map(id=>[id,{}]))});
  for(const m of r.members.values())if(m.ws)tx(m.ws,data);
}
function end(r){
  r.status='closed';r.screenShareActive=false;present(r);live.delete(r.id);
  for(const m of r.members.values())if(m.ws)m.ws.close(1000,'Room closed');
}
function leave(r,uid){
  const m=r.members.get(uid);if(!m)return;
  if(uid===r.hostId){end(r);return;}
  r.members.delete(uid);if(m.ws)m.ws.close(1000,'Left');
  if(r.controllerId===uid){r.controllerId=r.hostId;cast(r,'control_change',{hostId:r.hostId,controllerId:r.hostId,controllerName:r.members.get(r.hostId).name});}
  present(r);
}
function event(r,uid,ev,p,ws){
  const m=r.members.get(uid);if(!m||!p||typeof p!=='object'||Array.isArray(p))return false;
  const now=Date.now(),controller=uid===r.controllerId,host=uid===r.hostId;
  const identity={senderId:uid,senderName:m.name,senderAvatar:m.avatar,createdMs:now};
  let out,target;
  switch(ev){
    case 'chat_message':{
      if(!/^[a-zA-Z0-9_-]{1,90}$/.test(p.id||'')||typeof p.id!=='string'||!limit(p.text,500).trim())return false;
      if(r.history.has(p.id))return true;
      const parent=r.history.get(p.replyToMessageId);
      out={...identity,id:p.id,roomCode:r.id,type:'chat',text:limit(p.text,500),replyToMessageId:limit(p.replyToMessageId,90),replyToSenderName:parent?.senderName||limit(p.replyToSenderName,40),replyToText:limit(p.replyToText,160)};
      if(!/^~D\d{13}~/.test(out.text)){
        r.history.set(out.id,{...out,senderAvatar:''});
        if(r.history.size>80)r.history.delete(r.history.keys().next().value);
      }
      break;
    }
    case 'reaction':{
      const id=limit(p.id,600),emoji=limit(p.emoji,40);if(!id||!emoji)return false;
      if(/^hc2:[EX]:/.test(id)){
        const match=/^hc2:([EX]):([A-Za-z0-9_-]{1,90})(?::([\s\S]+))?$/.exec(id);if(!match)return false;
        const [,action,key,text]=match,old=r.history.get(key);
        if(old&&old.senderId!==uid)return false;
        if(old){
          if(action==='X')r.history.delete(key);
          else if(text&&text.trim()&&text.length<=500)old.text=text;
          else return false;
          for(const msg of r.history.values())if(msg.replyToMessageId===key)msg.replyToText=action==='X'?'Message removed':limit(text,160);
        }
      }
      out={...identity,id,emoji};break;
    }
    case 'browser_nav':
      if(!controller||!/^https?:\/\//i.test(limit(p.url,2048)))return false;
      r.currentUrl=limit(p.url,2048);r.pageTitle=limit(p.title,200);
      r.navSeq=Math.max(r.navSeq+1,Number.isSafeInteger(p.navSeq)?p.navSeq:0);r.scrollY=0;r.scrollRatio=0;
      out={senderId:uid,url:r.currentUrl,title:r.pageTitle,navSeq:r.navSeq};break;
    case 'browser_scroll':
      if(!controller)return false;
      r.scrollRatio=Math.max(0,Math.min(1,Number(p.scrollRatio)||0));r.scrollY=Math.max(0,Math.min(1e8,Number(p.scrollY)||0));
      r.scrollSeq=Math.max(r.scrollSeq+1,Number.isSafeInteger(p.scrollSeq)?p.scrollSeq:0);
      out={senderId:uid,scrollRatio:r.scrollRatio,scrollY:r.scrollY,scrollSeq:r.scrollSeq};break;
    case 'browser_mode':
      if(!(host||controller)||!['browser','screen_share'].includes(p.activeMode))return false;
      r.activeMode=p.activeMode;out={senderId:uid,activeMode:r.activeMode};break;
    case 'control_change':
      if(!host||!r.members.has(p.controllerId))return false;
      r.controllerId=p.controllerId;
      out={hostId:uid,controllerId:r.controllerId,controllerName:r.members.get(r.controllerId).name};break;
    case 'screen_status':case 'screen_frame':{
      if(!host)return false;
      const active=!!p.active,changed=r.screenShareActive!==active;
      r.screenShareActive=active;r.activeMode=active?'screen_share':'browser';
      r.screenShareFrameId=Number.isSafeInteger(p.frameId)?p.frameId:0;
      if(changed||ev==='screen_status')present(r);
      if(ev==='screen_status')return true;
      out={hostId:uid,frameId:r.screenShareFrameId,active,width:p.width,height:p.height,image:limit(p.image,450000)};break;
    }
    case 'webrtc_signal':
      if(!r.members.has(p.targetUid)||typeof p.payload!=='string'||p.payload.length>64000)return false;
      target=p.targetUid;out={...p,senderId:uid};break;
    default:return false;
  }
  cast(r,ev,out,ws,target);
  if(['control_change','browser_mode','browser_nav'].includes(ev))present(r);
  return true;
}
function ipKey(req){return (req.headers['x-forwarded-for']||req.socket.remoteAddress||'').split(',').pop().trim();}
app.post('/v3/rooms',express.json({limit:'512kb'}),(req,res)=>{
  res.set('Cache-Control','no-store');
  const uid=device(req),p=req.body||{},now=Date.now(),err=(status,error)=>res.status(status).json({error});
  if(!uid)return err(401,'Device identity unavailable.');
  const joining=p.action==='join'||p.action==='create';
  if(throttle('requests:'+uid,400)||joining&&(throttle('enter:'+uid,24)||throttle('ip:'+ipKey(req),180)))return err(429,'Please wait a minute before trying again.');
  const name=limit(p.name,40).trim(),avatar=limit(p.avatar,45000);
  let r=live.get(p.code);
  if(joining&&!name)return err(400,'Choose a username first.');
  if(p.action==='create'){
    if(live.size>=500)return err(503,'Server full. Try again later.');
    const id=code();
    r={id,roomName:limit(p.roomName,60).trim()||name+'’s room',hostId:uid,controllerId:uid,activeMode:'browser',status:'active',currentUrl:'https://www.webtoons.com/en/',pageTitle:'WEBTOON',scrollRatio:0,scrollY:0,navSeq:1,scrollSeq:0,screenShareActive:false,screenShareFrameId:0,createdAt:now,members:new Map(),history:new Map()};
    live.set(id,r);
  }
  if(!r)return err(404,'Room not found. Ask the host for a new code from the updated app.');
  if(joining){
    if(!r.members.has(uid)&&r.members.size>=12)return err(409,'This room is full.');
    const m=r.members.get(uid)||{};Object.assign(m,{name,avatar,last:now});r.members.set(uid,m);present(r);
    return res.json({room:state(r),history:[...r.history.values()]});
  }
  if(!r.members.has(uid))return err(403,'Join the room again.');
  if(p.action==='leave')leave(r,uid);
  else if(p.action==='close'&&r.hostId===uid)end(r);
  else if(p.action==='event'&&event(r,uid,p.event,p.data,null)){}
  else return err(403,'This action is not available to you.');
  res.json({ok:true});
});
app.get('/v3/health',(_,res)=>res.json({ok:true,version:3}));
function upgraded(req,socket,head){
  const uid=device(req);if(!uid)return reject(socket,401,'Unauthorized');
  peers.handleUpgrade(req,socket,head,ws=>{
    let room,member,count=0,windowStart=Date.now();
    ws.alive=true;ws.on('pong',()=>ws.alive=true);
    const timer=setTimeout(()=>{if(!room)ws.close(1008,'Join required');},12000);
    ws.on('error',()=>ws.terminate());
    ws.on('message',raw=>{
      try{
        if(Date.now()-windowStart>10000){windowStart=Date.now();count=0;}
        if(++count>400)return ws.close(1008,'Rate limit');
        const msg=JSON.parse(raw.toString());if(!msg||typeof msg!=='object')return;
        const reply=(status)=>tx(ws,JSON.stringify({topic:msg.topic,event:'phx_reply',ref:msg.ref,payload:{status,response:{}}}));
        if(msg.event==='heartbeat')return reply('ok');
        if(!room&&msg.event==='phx_join'){
          const match=/^realtime:room:([A-Z0-9]{6})$/.exec(msg.topic);
          const candidate=match&&live.get(match[1]);
          if(!candidate||!candidate.members.has(uid)){reply('error');return ws.close(1008,'Join required');}
          clearTimeout(timer);room=candidate;member=room.members.get(uid);
          if(member.ws&&member.ws!==ws)member.ws.close(1000,'Reconnected');
          member.ws=ws;reply('ok');present(room);cast(room,'room_history',{items:[...room.history.values()]},null,uid);return;
        }
        if(room&&member.ws===ws&&msg.topic==='realtime:room:'+room.id&&msg.event==='broadcast')
          event(room,uid,msg.payload.event,msg.payload.payload,ws);
      }catch{}
    });
    ws.on('close',()=>{clearTimeout(timer);if(member&&member.ws===ws){member.ws=null;member.last=Date.now();}});
  });
}
setInterval(()=>{
  for(const ws of peers.clients){if(!ws.alive)ws.terminate();else{ws.alive=false;ws.ping();}}
  for(const [k,b] of budgets)if(b.until<Date.now())budgets.delete(k);
  for(const r of live.values())for(const [uid,m] of r.members)if(!m.ws&&Date.now()-m.last>180000){leave(r,uid);if(uid===r.hostId)break;}
},25000).unref();

server.listen(PORT,'0.0.0.0',()=>console.log(`Huddle standalone relay listening on :${PORT}`));
function shutdown(){
  for(const peers of rooms.values())for(const peer of peers)peer.close(1012,'Server restart');
  server.close(()=>process.exit(0)); setTimeout(()=>process.exit(1),8000).unref();
}
process.on('SIGTERM',shutdown); process.on('SIGINT',shutdown);

