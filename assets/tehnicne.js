// Imena in čas iz FIBA, število iz ekipnega zapisnika KZS. Brez pripisa posameznemu sodniku.
const Tehnicne=(()=>{
  const el=id=>document.getElementById(id),esc=Court.esc;
  const kinds={technical:'Igralec',coachTechnical:'Trener',benchTechnical:'Klop',technicalOther:'Drugo'};
  const labels={technical:'Igralci',coachTechnical:'Trenerji',benchTechnical:'Klop',technicalOther:'Drugo'};
  const modes={events:'Dogodki',people:'Prejemniki',refs:'Trojke',clubs:'Klubi'};
  const norm=s=>String(s||'').trim().toLowerCase().normalize('NFD').replace(/[\u0300-\u036f]/g,'').replaceAll('đ','d').replace(/\s+/g,' ');
  // Spremembi sponzorskega imena med sezonama 2025/26 in 2026/27.
  const aliases=new Map([['Laško','Thermana Laško'],['Voga Grosuplje','Grosuplje']]);
  const club=t=>{const name=normalizeTeamName(t.trim()).trim();return aliases.get(name)||name};
  const formerNames=new Map([...aliases].map(([old,name])=>[name,old]));
  const clubSearch=t=>[t,club(t),formerNames.get(club(t))].join(' ');
  const crew=g=>g.refs.filter(Boolean).slice().sort((a,b)=>a.localeCompare(b,'sl')).join(' · ');
  const date=new Intl.DateTimeFormat('sl-SI',{day:'numeric',month:'numeric',year:'numeric',timeZone:'Europe/Ljubljana'});
  const selected=()=>el('tab-tehnicne').classList.contains('active');
  let data,serial=0,next='',state,nextQuery='';
  const bothAndAll='obe-ligi-vse-sezone';
  // Skupni izbiri sta omejeni na pregled tehničnih napak. Globalna liga in sezona ostaneta veljavni.
  function context(tab){
    const active=tab==='tehnicne'&&state,lg=el('sk-league'),sid=el('season-select');
    const custom=(select,value,text,on)=>{
      const option=select.querySelector('option[value="'+value+'"]');
      if(on&&!option)select.add(new Option(text,value));
      if(!on&&option)option.remove();
    };
    const reset=lg.querySelector('[value="both"]')||sid.querySelector('[value="all"]');
    if(!active&&!reset)return;
    custom(lg,'both','Obe ligi',active);
    custom(sid,'all','Vse sezone',active&&(currentLeague!=='liga3'||state.both));
    lg.value=active&&state.both?'both':currentLeague;
    el('hdr-title').textContent=active&&state.both?'Obe ligi':getLg().name;
    sid.value=active&&state.all?'all':String(_currentSeason);
  }
  const perPage=10;
  function button(type='',id='',title='Tehnične napake'){
    if(currentLeague==='liga3'&&type)return '';
    return `<button type="button" class="ct-btn tf-open" data-kind="${esc(type)}" data-id="${esc(id)}" onclick="Tehnicne.open(this)">${esc(title)} ↗</button>`;
  }
  function open(b){
    const {kind,id}=b.dataset;
    route(kind?new URLSearchParams({[kind]:id}).toString():'');
  }
  function route(arg){
    next=arg||'';
    showTab('tehnicne');
  }
  function params(){
    const out=new URLSearchParams();
    if(state.both)out.set('lige','obe');
    if(state.all)out.set('sezone','vse');
    if(state.mode!==(state.all?'clubs':'events'))out.set('pogled',state.mode);
    if(state.scope)out.set(state.scope,state.value);
    if(state.kind)out.set('vrsta',state.kind);
    if(state.page&&!state.q)out.set('stran',state.page+1);
    // Prosto vnesenega besedila ne dodajamo v URL.
    const encoded=out.toString();
    if(encoded==='lige=obe')return 'vse';
    if(encoded==='sezone=vse')return 'vse-sezone';
    if(encoded==='lige=obe&sezone=vse')return bothAndAll;
    return encoded;
  }
  function query(arg){
    if(arg==='vse')return new URLSearchParams('lige=obe');
    if(arg==='vse-sezone')return new URLSearchParams('sezone=vse');
    if(arg===bothAndAll)return new URLSearchParams('lige=obe&sezone=vse');
    return new URLSearchParams(arg);
  }
  function parse(arg){
    const p=query(arg),both=p.get('lige')==='obe';
    const all=p.get('sezone')==='vse'&&(both||currentLeague!=='liga3');
    const scope=['igralec','ekipa','sodnik','tekma'].find(k=>p.get(k));
    return {all,both,mode:Object.hasOwn(modes,p.get('pogled'))?p.get('pogled'):all?'clubs':'events',
      scope,value:scope?p.get(scope):'',page:Math.max(0,parseInt(p.get('stran'),10)-1||0),
      kind:Object.hasOwn(kinds,p.get('vrsta'))?p.get('vrsta'):'',q:''};
  }
  async function change(method,v){
    const keep=selected()&&state,p=query(keep?params():'');
    const q=keep?state.q:'';
    if(method==='league'){
      if(v==='both')p.set('lige','obe');
      else{
        p.delete('lige');
        for(const k of ['igralec','ekipa','tekma','sodnik'])p.delete(k);
        if(v==='liga3')p.delete('sezone');
        await switchLeague(v);
      }
    }else{
      p.delete('tekma');
      if(v==='all'){
        p.set('sezone','vse');
        p.set('pogled',state.mode==='people'?'people':'clubs');
      }else{
        if(state?.all)p.set('pogled',state.mode);
        p.delete('sezone');
        await switchSeason(+v);
      }
    }
    if(!keep)return;
    p.delete('stran');
    nextQuery=q;
    route(p.toString());
  }
  function filter(key,v){
    state[key]=v;
    if(key!=='page')state.page=0;
    if(key==='scope'){state.value='';state.q='';el('tf-search').value=''}
    paint();
    if(key==='page')el('tf-toolbar').scrollIntoView({block:'start'});
  }
  async function show(retry=false){
    const token=++serial,sid=_currentSeason,root=el('tf-root');
    if(!retry){state=parse(next);next='';state.q=nextQuery;nextQuery=''}
    context('tehnicne');
    if(currentLeague==='liga3'&&!state.both){
      root.innerHTML=`<section class="ct-panel"><h2>3. SKL</h2><p>V zapisnikih 3. SKL tehnične napake niso označene posebej. Števila in prejemnikov zato ne moremo prikazati.</p><button class="ct-btn" onclick="Tehnicne.route('vse')">Poglej 1. in 2. SKL →</button></section>`;
      return;
    }
    root.innerHTML='<p class="ct-meta" role="status">Nalagam zapisnike …</p>';
    try{
      const seasons=state.all?[...new Set([SEASON_ID,...Object.keys(await loadSeasonsManifest()).map(Number)])]
        .filter(n=>Number.isInteger(n)&&n>=26&&n<=SEASON_ID).sort((a,b)=>b-a):[sid];
      const payloads=await Promise.all(seasons.map(async season=>{
        const response=await fetch(GITHUB_RAW+'/tehnicne_s'+season+'.json',{cache:'no-cache'});
        if(!response.ok)throw Error('HTTP '+response.status);
        const payload=await response.json();
        if(payload.season!==season||!Array.isArray(payload.games))throw Error('Sezona');
        return payload;
      }));
      if(!selected()||token!==serial||sid!==_currentSeason)return;
      data={seasons,games:payloads.flatMap(p=>p.games.map(g=>({...g,season:p.season}))),
        skipped:[0,1].map(i=>payloads.reduce((n,p)=>n+p.skipped[i],0))};
      root.innerHTML=`<section class="ct-panel tf-summary" id="tf-summary" aria-live="polite"></section>
        <div class="tf-toolbar" id="tf-toolbar">
          <div class="tf-views" aria-label="Razvrstitev" role="group">${Object.entries(modes).map(([v,t])=>`<button data-mode="${v}" onclick="Tehnicne.filter('mode',this.dataset.mode)">${t}</button>`).join('')}</div>
          <div class="tf-fields"><input type="search" aria-label="Poišči prejemnika, klub ali sodnika" placeholder="Prejemnik, klub ali sodnik" id="tf-search" oninput="Tehnicne.filter('q',this.value)">
          <select id="tf-kind" aria-label="Vrsta tehnične napake" onchange="Tehnicne.filter('kind',this.value)"><option value="">Vse vrste</option>
          ${Object.entries(labels).filter(([k])=>k!=='technicalOther'||data.games.some(g=>g.events.some(e=>e.kind===k))).map(([k,v])=>`<option value="${k}">${v}</option>`).join('')}</select></div>
        </div><div id="tf-scope"></div>
        <div class="tf-note">Pri vsaki tekmi je navedena sodniška zasedba. Zapisnik ne pove, kdo od sodnikov je dosodil napako.</div>
        <p id="tf-legend" class="tf-note" hidden>0 pomeni nastop brez izbranih napak. Črtica pomeni, da klub v izbrani ligi in sezoni nima zabeležene tekme.</p>
        <div id="tf-list" class="ct-panel"></div><div class="tf-pager" id="tf-pager"></div>
        <details class="ct-panel tf-method"><summary>Kako berem podatke?</summary>
          <p>Število tehničnih napak za vsako ekipo in vrsto povzema zapisnik KZS. Čas in rezultat ob dogodku sta iz FIBA LiveStats. Ura kaže preostanek četrtine ali podaljška, rezultat je prikazan v vrstnem redu domači – gostje.</p>
          <p>Pri napaki trenerja je navedeno ime glavnega trenerja iz zapisnika tiste tekme. Napaka klopi pripada ekipi. Če dogodek ni razviden, ga štejemo brez ugibanja o imenu ali času.</p>
          <p>Trojke združujemo ne glede na vrstni red imen. Pri klubih štejemo njihove prejete tehnične napake. Delež tekem primerja tekme z izbranimi dogodki z vsemi tekmami te zasedbe ali kluba v izbranih ligah.</p>
          <p>V primerjavi sezon sta Laško in Thermana Laško združena pod imenom Thermana Laško, Voga Grosuplje in Grosuplje pa pod imenom Grosuplje. Ob izbiri ene lige se štejejo samo tekme te lige.</p>
          <p>Vir podatkov za 3. SKL ne vsebuje ločenih tehničnih napak.</p></details>`;
      el('tf-search').value=state.q;
      paint();
    }catch(e){
      if(token===serial)root.innerHTML='<p role="status">Podatkov za izbrani pregled ni bilo mogoče naložiti.</p><button class="ct-btn" onclick="Tehnicne.show(true)">Poskusi znova</button>';
      console.warn('Tehnične napake',e);
    }
  }
  function matchesScope(x){
    switch(state.scope){
      case 'igralec':return x.e.pid!=null&&String(x.e.pid)===state.value;
      case 'ekipa':return club(x.team)===club(state.value);
      case 'sodnik':return x.g.refs.some(n=>n&&norm(n)===norm(state.value));
      case 'tekma':return String(x.g.id)===state.value;
      default:return true;
    }
  }
  function link(g,kind,arg,text){
    const season=g.season===SEASON_ID?'':'?s='+g.season;
    return `<a href="#/liga${g.lg}/${kind}/${encodeURIComponent(arg)}${season}">${esc(text)}</a>`;
  }
  function entry({g,e,team,name}){
    const at=e.clock?(e.ot?'Podaljšek '+e.period:e.period+'. četrtina')+' · '+e.clock:'Le seštevek KZS';
    const phase=g.phase==='Redni del'?g.round+'. kolo':g.phase;
    const person=e.pid?link(g,'igralec',e.pid,name):esc(name);
    return `<article class="tf-event">
      <div class="tf-who"><span class="tf-category tf-${e.kind}">${kinds[e.kind]}</span>
      <strong>${person}</strong>${e.kind==='benchTechnical'?'':`<small>${esc(team)}</small>`}</div>
      <div class="tf-game"><small>${date.format(new Date(g.date))} · ${g.lg}. SKL · ${esc(phase)}</small>
        <strong>${link(g,'tekma',g.id,g.teams.join(' – '))} ↗</strong>
        <small>${esc(at)} ${e.score?`<b>${e.score.join(' : ')}</b>`:''}</small></div>
      <div class="tf-refs"><small>${g.refs.filter(Boolean).length===3?'Sodniška trojka':'Sodniška zasedba'}</small>
        <span>${esc(g.refs.filter(Boolean).join(' · ')||'Podatek ni objavljen')}</span>
        ${/^\d+$/.test(g.revision?.[0])?`<a class="tf-source" href="https://fibalivestats.dcd.shared.geniussports.com/u/KZS/${g.revision[0]}/" target="_blank" rel="noopener noreferrer">FIBA LiveStats ↗</a>`:''}</div>
      </article>`;
  }
  const gameCount=list=>new Set(list.map(x=>x.g.id)).size;
  function comparison(rows,games){
    const groups=new Map(),played=new Map(),mode=state.mode,years=data.seasons;
    const add=(key,label)=>{
      if(!groups.has(key))groups.set(key,{label,list:[],played:played.get(key)||new Map(),counts:new Map()});
      return groups.get(key);
    };
    const q=norm(state.q);
    const relevant=g=>state.scope==='sodnik'?g.refs.some(n=>norm(n)===norm(state.value)):
      state.scope==='tekma'?g.id===+state.value:true;
    if(mode==='clubs'){
      // Nastop kluba je neodvisen od iskanega prejemnika, sodnika ali vrste napake.
      for(const g of games){
        for(const t of g.teams){
          const key=club(t);
          if(!played.has(key))played.set(key,new Map());
          played.get(key).set(g.season,g.lg);
          if(state.scope==='igralec'||!relevant(g))continue;
          if(state.scope==='ekipa'&&key!==club(state.value))continue;
          if(q&&!norm(clubSearch(t)).includes(q))continue;
          add(key,key);
        }
      }
    }
    for(const x of rows){
      const {g,e,team,name}=x;
      let key=club(team),label=key;
      if(mode==='people'){
        label=e.kind==='benchTechnical'?'Klop':name;
        key=[e.kind,e.pid||norm(label),club(team)].join('|');
      }else if(mode==='refs'){
        label=crew(g)||'Neznana zasedba';
        key=g.refs.every(Boolean)?label:'game'+g.id;
      }
      const group=add(key,label);
      group.list.push(x);
      group.counts.set(g.season,(group.counts.get(g.season)||0)+1);
    }
    const ordered=[...groups.values()].sort((a,b)=>b.list.length-a.list.length||a.label.localeCompare(b.label,'sl'));
    if(!ordered.length)return '';
    const caption=mode==='clubs'?'Klub':mode==='people'?'Prejemnik in klub':'Sodniška trojka';
    const heading=`<div class="tf-year-line tf-year-head"><span>${caption}</span>${years.map(y=>`<span>${esc(seasonLabel(y))}</span>`).join('')}<span>Skupaj</span></div>`;
    const numbers=group=>years.map(y=>{
      const n=group.counts.get(y)||0;
      const absent=mode==='clubs'&&!group.played.has(y)&&!n;
      const league=group.played.get(y);
      return `<span class="tf-cell" aria-label="${esc(seasonLabel(y))} · ${absent?'brez nastopa':n}">${absent?'—':n}${state.both&&league?`<small>${league}. SKL</small>`:''}</span>`;
    }).join('');
    const body=ordered.map(group=>{
      const {label,list}=group;
      const first=list[0];
      const sub=mode==='people'?kinds[first.e.kind]+' · '+club(first.team):'';
      const tag=list.length?'summary':'div';
      const line=`<${tag} class="tf-year-line"><span class="tf-year-club">${esc(label)}${sub?`<small>${esc(sub)}</small>`:''}</span>${numbers(group)}<b>${list.length}</b></${tag}>`;
      return list.length?`<details class="tf-year-item">${line}<div class="tf-year-games">${list.map(entry).join('')}</div></details>`:`<div class="tf-year-item">${line}</div>`;
    }).join('');
    const footer=`<div class="tf-year-line tf-year-footer"><span>Skupaj</span>${years.map(y=>`<span>${rows.filter(x=>x.g.season===y).length}</span>`).join('')}<b>${rows.length}</b></div>`;
    return `<div class="tf-years" style="--years:${years.length}">${heading}${body}${footer}</div>`;
  }
  function groupRows(rows,games){
    const by=state.mode,groups=new Map();
    for(const x of rows){
      const {e,g,name,team}=x;
      let key,label;
      if(by==='refs'){
        label=crew(g)||'Neznana zasedba';key=g.refs.every(Boolean)?label:'game'+g.id;
      }else if(by==='clubs'){label=team;key=club(team)}
      else{
        label=e.kind==='benchTechnical'?'Klop · '+team:e.name?name:name+' · '+team;
        key=e.kind+'-'+(e.pid??norm(label));
      }
      if(!groups.has(key))groups.set(key,{label,list:[],key});
      groups.get(key).list.push(x);
    }
    const sorted=[...groups.values()].sort((a,b)=>b.list.length-a.list.length||a.label.localeCompare(b.label,'sl'));
    const max=sorted[0]?.list.length||1;
    return sorted.map(({label,list,key})=>{
      const ref=by==='refs',person=by==='people';
      const total=person?0:games.filter(g=>ref?(g.refs.every(Boolean)?crew(g):'game'+g.id)===key:g.teams.some(t=>club(t)===key)).length;
      const sub=person?[kinds[list[0].e.kind],...new Set(list.map(x=>x.team))].join(' · '):'Tekme z dogodki · '+gameCount(list)+' od '+total;
      return `<details class="tf-group"><summary><span class="tf-place"><strong>${esc(label)}</strong><small>${esc(sub)}</small></span>
      <span class="tf-meter"><i style="width:${100*list.length/max}%"></i></span><b>${list.length}</b></summary>
      <div>${list.map(entry).join('')}</div></details>`;
    });
  }
  function paint(){
    const {scope,value,kind,mode,both}=state;
    const games=data.games.filter(g=>both||'liga'+g.lg===currentLeague);
    const unavailable=data.skipped.reduce((s,n,i)=>s+(both||currentLeague==='liga'+(i+1)?n:0),0);
    const scoped=games.flatMap(g=>g.events.map(e=>{
      const team=g.teams[e.side];
      const name=e.kind==='benchTechnical'?team:e.name||(e.kind==='technical'?'Igralec brez imena':e.kind==='coachTechnical'?'Trener brez imena':'Neznani prejemnik');
      return {g,e,team,name};
    })).filter(matchesScope);
    const q=norm(state.q);
    const rows=scoped.filter(({e,name,team,g})=>(!kind||e.kind===kind)&&(!q||norm([name,clubSearch(team),...g.refs].join(' ')).includes(q)));
    const counts=Object.entries(labels).map(([key,title])=>({key,title,n:rows.filter(x=>x.e.kind===key).length})).filter(x=>x.n||x.key!=='technicalOther');
    const leagues=both?'1. in 2. SKL':currentLeague==='liga1'?'Liga OTP banka':'2. SKL';
    const relevant=games.filter(g=>scope==='sodnik'?g.refs.some(n=>norm(n)===norm(value)):scope==='ekipa'?g.teams.some(t=>club(t)===club(value)):scope==='tekma'?String(g.id)===value:true);
    el('tf-summary').innerHTML=`<div class="tf-line"><small>${leagues} · ${state.all?'Vse sezone':esc(seasonLabel())}</small>
      <div class="tf-toggles">${currentLeague!=='liga3'?`<button class="ct-btn" aria-pressed="${both}" onclick="Tehnicne.filter('both',${!both})">Obe ligi</button>`:''}
      <button class="ct-btn" aria-pressed="${state.all}" onclick="Tehnicne.change('season',${state.all?_currentSeason:"'all'"})">Vse sezone</button></div></div>
      <div class="tf-total"><div>
      <div><b>${rows.length}</b> <span>tehničn${sklon(rows.length%100,['a napaka','i napaki','e napake','ih napak'])}</span></div>
      <small>Tekme z dogodki · ${gameCount(rows)}${scope==='igralec'?'':' od '+relevant.length}</small></div>
      <div class="tf-split"><div class="tf-strip" aria-hidden="true">${counts.filter(x=>x.n).map(x=>`<i class="tf-${x.key}" style="flex:${x.n}"></i>`).join('')}</div>
      <div class="tf-labels">${counts.map(x=>`<span class="tf-${x.key}">${x.title} <b>${x.n}</b></span>`).join('')}</div></div></div>
      ${unavailable?`<p>Izpuščene tekme brez ekipnega seštevka · ${unavailable}</p>`:''}`;
    el('tf-kind').value=kind;
    document.querySelectorAll('#tf-toolbar [data-mode]').forEach(b=>b.setAttribute('aria-pressed',mode===b.dataset.mode));
    const first=scoped[0],player=scope==='igralec'&&Court.player(+value);
    const title=scope==='igralec'?(first?.name||player?.[F.name]||'Igralec'):scope==='tekma'?(relevant[0]?.teams.join(' – ')||'Tekma'):scope==='sodnik'?'Na tekmah sodnika · '+value:value;
    el('tf-scope').innerHTML=scope?`<button class="ct-btn" onclick="Tehnicne.filter('scope','')" aria-label="Odstrani filter">${esc(title)} ×</button>`:'';
    const compare=state.all&&mode!=='events';
    const list=compare?[comparison(rows,games)]:mode==='events'?rows.map(entry):groupRows(rows,games);
    el('tf-legend').hidden=!(compare&&mode==='clubs');
    context('tehnicne');
    const pages=Math.max(1,Math.ceil(list.length/perPage));
    state.page=Math.min(pages-1,state.page);
    const start=state.page*perPage;
    el('tf-list').innerHTML=list.slice(start,start+perPage).join('')||'<p class="ct-meta">Za izbrani pregled ni zabeleženih dogodkov.</p>';
    el('tf-pager').innerHTML=pages>1?`<button class="ct-btn" ${state.page===0?'disabled':''} onclick="Tehnicne.filter('page',${state.page-1})">‹ Nazaj</button>
      <span>${start+1}–${Math.min(list.length,start+perPage)} od ${list.length}</span>
      <button class="ct-btn" ${state.page===pages-1?'disabled':''} onclick="Tehnicne.filter('page',${state.page+1})">Naprej ›</button>`:'';
    _routeWrite([currentLeague,'tehnicne',params()]);
  }
  function keepForDetail(kind){
    return (kind==='tekma'||kind==='igralec')&&selected()&&data?.seasons.includes(_currentSeason)&&(state.both||state.all)&&el('tf-list');
  }
  function returnPath(tab){
    return tab==='tehnicne'&&state?[currentLeague,tab,params()]:[currentLeague,tab];
  }
  function resume(){
    showTabDirect('tehnicne');
    context('tehnicne');
  }
  return {button,open,route,change,filter,show,keepForDetail,returnPath,resume,context};
})();
