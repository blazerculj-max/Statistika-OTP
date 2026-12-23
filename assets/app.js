// ═══════════════════════════════════════════════════
// CONFIG
// ═══════════════════════════════════════════════════
const API = 'https://api.kzs.si/api/v1/public';
// Podatki se berejo z iste strani (GitHub Pages), ne vec z
// raw.githubusercontent.com. Raw ima svoj CDN predpomnilnik, ki ga stran ne
// more obiti niti z ?cb= niti s cache:'no-cache' — preverjeno 3.10.2026, ko je
// Pages ze strezel nove mladinske podatke, raw pa se vedno stare. Posledica je
// bila, da se posodobitve niso pokazale. Relativna pot resi oboje: isti izvor,
// isti predpomnilnik kot stran, in deluje tudi na lokalnem strezniku.
const GITHUB_RAW = 'data';
// Naslov strani na deljenih karticah. Kartice ga izrisujejo IZ TE konstante,
// zato je ob prehodu na lastno domeno treba popraviti samo ti dve vrstici.
// SITE_LABEL je brez "https://" in brez koncne posevnice — na kartici se bere
// kot napis, ne kot povezava.
// Lasten posrednik (Cloudflare Worker) za FIBA LiveStats. FIBA ne poslje
// glave access-control-allow-origin, zato je brskalnik ne sme brati
// neposredno; vsi brezplacni javni posredniki, ki smo jih preizkusili, pa so
// mrtvi (codetabs 522, allorigins 500, corsproxy 401, cors.lol 429 ...).
// Preko tega gresta zivi boxscore IN zivi play-by-play.
const FIBA_PROXY = 'https://floral-bush-24fe.blazerculj.workers.dev/?id=';
const SITE_URL   = 'https://blazerculj-max.github.io/Statistika-OTP/';
const SITE_LABEL = 'blazerculj-max.github.io/Statistika-OTP';
// Starejši podatki sprožijo nalaganje z API-ja: več sto klicev iz brskalnika, na
// telefonu minuta čakanja. Zagoni na 6 ur včasih zamujajo, zato meja ni tesna.
const GITHUB_MAX_AGE = 24 * 3600 * 1000;
// Privzeta trenutna sezona. Prava vrednost pride iz seasons.json ("current"),
// ki ga vzdržuje fetcher — ob novi sezoni ni treba nič ročno spreminjati.
let SEASON_ID = 26;
let _currentSeason = SEASON_ID; // izbrana sezona v aplikaciji (lahko arhivska)
let _seasonSwitched = false;    // je uporabnik ročno izbral sezono?
let _availableSeasons = null;   // napolni se iz seasons.json
// Naloži manifest sezon (katere arhivske sezone obstajajo + katera je trenutna)
async function loadSeasonsManifest(){
  if(_availableSeasons)return _availableSeasons;
  try{
    const resp=await fetch(GITHUB_RAW+'/seasons.json',{cache:'no-cache'});
    if(resp.ok){
      const data=await resp.json();
      _availableSeasons=data.seasons||{};
      const cur=parseInt(data.current);
      if(Number.isFinite(cur)&&cur!==SEASON_ID){
        SEASON_ID=cur;
        if(!_seasonSwitched)_currentSeason=cur; // uporabnik še ni izbral arhiva
      }
    }
  }catch(e){_availableSeasons={};}
  return _availableSeasons||{};
}

// Cache ključ glede na ligo + sezono (ločen cache za vsako sezono)
// URL do katerekoli podatkovne datoteke za dano sezono.
// Trenutna sezona → živa datoteka (npr. liga1_pregled.json),
// arhivska        → ista datoteka s pripono _s{ID} (liga1_pregled_s26.json).
// Arhiv ustvari scripts/archive_season.py po isti konvenciji.
function seasonFileUrl(base, seasonId){
  const sid = (seasonId===undefined||seasonId===null) ? _currentSeason : seasonId;
  return GITHUB_RAW+'/'+base+(sid===SEASON_ID ? '' : '_s'+sid)+'.json';
}

// URL do stats datoteke za dano ligo + sezono
function seasonStatsUrl(leagueKey, seasonId){
  return seasonFileUrl(leagueKey+'_stats', seasonId);
}

// Ime sezone za prikaz ("2025/26"). Brez argumenta = trenutno izbrana sezona.
function seasonLabel(seasonId){
  const sid = (seasonId===undefined||seasonId===null) ? _currentSeason : seasonId;
  return (typeof SEASON_NAMES!=='undefined' && SEASON_NAMES[sid]) || ('Sezona '+sid);
}

// Osveži napise sezone v naslovu strani in v junaku (po nalaganju seasons.json).
// Naslov sestavimo, ne popravljamo: statični <title> je namenoma brez letnice
// (glej komentar ob og: oznakah), zato prejšnji replace(/\d{4}\/\d{2}/) ne bi
// imel česa zamenjati.
function refreshSeasonLabels(){
  const lbl = seasonLabel();
  try{ document.title = 'Slovenska košarka · ' + lbl; }catch(e){}
  const eb = document.querySelector('.hero-eyebrow');
  if(eb) eb.textContent = 'Sezona ' + lbl;
}

// ─── Odkrivanje competitionId + faz iz KZS API (za rezervno pot brez GitHuba) ───
// Tekmovanja poiščemo po imenu + spolu + rangu, ker se ID vsako sezono spremeni.
// Faze (vključno s končnico, ki jo KZS doda med sezono) beremo iz /competitions/{id}.
const LEAGUE_API_SPEC = {
  liga1: {name:'Liga OTP banka', gender:'MALE', rank:'FIRST'},
  liga2: {name:'2. SKL',         gender:'MALE', rank:'SECOND'},
  liga3: {name:'3. SKL',         gender:'MALE', rank:'THIRD'},
};
const _leagueApiCache = {};
async function resolveLeagueApi(leagueKey, seasonId){
  const sid = (seasonId===undefined||seasonId===null) ? _currentSeason : seasonId;
  const ck = leagueKey+'_'+sid;
  if(_leagueApiCache[ck]) return _leagueApiCache[ck];
  const spec = LEAGUE_API_SPEC[leagueKey];
  if(!spec) return null;
  try{
    const cs = await (await fetch(`${API}/competitions/?seasonId=${sid}`)).json();
    const c = (cs.data?.items||[]).find(x =>
      x.name===spec.name && x.gender===spec.gender && x.rank===spec.rank);
    if(!c) return null;
    const det = await (await fetch(`${API}/competitions/${c.id}`)).json();
    const phases = (det.data?.phases||[]).map(p => ({
      id: p.id, name: p.name||'',
      groups: (p.groups||[]).map(g=>g.id).filter(Boolean)
    }));
    const out = {id: c.id, name: c.name, phases};
    _leagueApiCache[ck] = out;
    return out;
  }catch(e){ return null; }
}

// ═══════════════════════════════════════════════════
// 3x3 DRŽAVC — podatki (FIBA play). Kategorija Člani/open moški.
// Vir: play.fiba3x3.com/api/v2/category/{categoryId}/teams
// Posodobi z fetch skriptom za vsak turnir sezone.
// ═══════════════════════════════════════════════════
const DRZAVC_3X3 = {
  season: '2026',
  tournaments: [
    {
      name: 'Državc Portorož',
      eventId: '4fe284ac-9856-4ed7-8f23-7e5465048fee',
      categoryId: '486acd00-51c0-4b30-bfd1-0309dd605f67',
      date: '2026-06-13',
      status: 'completed',
      podium: ["AŽ masažni studio","SLO U23","Optika Sever","dLuft Lj - Center"],
      teams: [
        {name:"3x3 Weclean Koroška", players:[
          {first:"Gašper",last:"Popič",age:18,rank:null,img:null},
          {first:"Mark",last:"Molicnik",age:18,rank:null,img:null},
          {first:"Nejc",last:"Trup",age:21,rank:null,img:null},
          {first:"Nik",last:"Geč",age:19,rank:null,img:null}
        ]},
        {name:"AŽ masažni studio", players:[
          {first:"Domen",last:"Močnik",age:24,rank:null,img:null},
          {first:"Maks",last:"Mrgole",age:25,rank:null,img:null},
          {first:"Matic",last:"Lamut",age:23,rank:null,img:null},
          {first:"Matija",last:"Kalan",age:24,rank:null,img:null}
        ]},
        {name:"Fullhaus", players:[
          {first:"Alen",last:"Džaferagić",age:18,rank:null,img:null},
          {first:"David",last:"Strušnik",age:19,rank:null,img:null},
          {first:"Val",last:"Svenšek",age:22,rank:null,img:null},
          {first:"Žiga",last:"Pezdir",age:18,rank:null,img:null}
        ]},
        {name:"Klančar Žerjavi", players:[
          {first:"Aljaž",last:"Tavčar",age:24,rank:null,img:null},
          {first:"Enej",last:"Geržel",age:19,rank:null,img:null},
          {first:"Tilen",last:"Kogoj",age:20,rank:null,img:null},
          {first:"Timon",last:"Bubnič",age:23,rank:null,img:null}
        ]},
        {name:"Nomago", players:[
          {first:"Jakob",last:"Jesih",age:30,rank:null,img:null},
          {first:"Mark",last:"Hudobivnik",age:36,rank:null,img:null},
          {first:"Matic",last:"Hudobivnik",age:36,rank:null,img:null},
          {first:"Tim",last:"Vrbančič",age:36,rank:null,img:null}
        ]},
        {name:"Optika Sever", players:[
          {first:"Luka",last:"Ferjancic",age:26,rank:null,img:null},
          {first:"Nejc",last:"Leben",age:26,rank:null,img:null},
          {first:"Vid",last:"Rener",age:24,rank:null,img:null},
          {first:"Žiga",last:"Ferjančič",age:23,rank:null,img:null}
        ]},
        {name:"Quadass", players:[
          {first:"Jan",last:"Barbarič",age:30,rank:null,img:null},
          {first:"Miha",last:"Stanovnik",age:17,rank:null,img:null},
          {first:"Nejc",last:"Zupan",age:30,rank:null,img:null},
          {first:"Isa",last:"Haliti",age:19,rank:null,img:null}
        ]},
        {name:"RC Sobota 3x3", players:[
          {first:"Aljaž",last:"Sovič",age:22,rank:null,img:null},
          {first:"Aljaž",last:"Škof",age:24,rank:null,img:null},
          {first:"Filip",last:"Razdevšek",age:20,rank:null,img:null},
          {first:"Leon",last:"Zver",age:36,rank:null,img:null}
        ]},
        {name:"Rehab studio 3x3", players:[
          {first:"Blaž",last:"Janežič",age:26,rank:null,img:null},
          {first:"David",last:"Kopitar",age:26,rank:null,img:null},
          {first:"Luka",last:"Lampret",age:22,rank:null,img:null},
          {first:"Nejc",last:"Grajzar",age:25,rank:null,img:null}
        ]},
        {name:"SLO U23", players:[
          {first:"Lon",last:"Ličan",age:21,rank:null,img:null},
          {first:"Tadej",last:"Colnarič",age:20,rank:null,img:null},
          {first:"Vito",last:"Bajazet",age:21,rank:null,img:null},
          {first:"Mark Filip",last:"Ivankovič",age:23,rank:null,img:null}
        ]},
        {name:"Zphone", players:[
          {first:"Luka",last:"Grum",age:34,rank:null,img:null},
          {first:"Matjaž",last:"Korez",age:25,rank:null,img:null},
          {first:"Tomaz",last:"Jereb",age:34,rank:null,img:null},
          {first:"Žiga",last:"Klančnik",age:31,rank:null,img:null}
        ]},
        {name:"dLuft Lj - Center", players:[
          {first:"Gašper",last:"Jordan Rojko",age:30,rank:null,img:null},
          {first:"Nemanja",last:"Scekic",age:25,rank:null,img:null},
          {first:"Vito",last:"Smojver",age:24,rank:null,img:null},
          {first:"Žiga",last:"Habat",age:28,rank:null,img:null}
        ]}
      ]
    },
    {
      name: 'Državc Škofja Loka',
      eventId: 'e2bbe5b4-fcb3-4bc3-8341-c7a02208ee0e',
      categoryId: '8512d4de-5194-4687-931d-09f82f5833f7',
      date: '2026-05-30',
      status: 'completed',
      podium: ['dLuft Lj - Center','AŽ masažni studio','Rehab studio 3x3','3x3 Fridro Koroška'],
      teams: [
        {name:'3x3 FULLHAUS', players:[
          {first:'David',last:'Strušnik',age:19,rank:1407,img:'https://assets.fiba3x3.com/images/Member/f/f/e/5/ffe57f69-36b3-49b0-b659-5764dcc537c0/profile.80x80.png'},
          {first:'Žiga',last:'Pezdir',age:18,rank:1444,img:null},
          {first:'Alen',last:'Džaferagić',age:18,rank:1045,img:null},
          {first:'Val',last:'Svenšek',age:22,rank:85,img:null},
          {first:'Lovro',last:'Pulević',age:19,rank:40,img:null}
        ]},
        {name:'3x3 Fridro Koroška', players:[
          {first:'Jure',last:'Ličen',age:26,rank:6964,img:'https://assets.fiba3x3.com/images/Member/0/9/2/f/092f5ec1-2168-42fc-b553-c5aa48939388/profile.80x80.png'},
          {first:'Milorad',last:'Sedlarević',age:32,rank:6769,img:'https://assets.fiba3x3.com/images/Member/5/a/0/c/5a0c1cd5-7cfe-4126-8306-4f794b3d3298/profile.80x80.png'},
          {first:'Marko',last:'Vranjković',age:36,rank:1550,img:'https://assets.fiba3x3.com/images/Member/1/d/e/a/1deac944-d234-4010-9840-806a5f25fcba/profile.80x80.png'},
          {first:'Adrian',last:'Hirschmann',age:26,rank:520,img:'https://assets.fiba3x3.com/images/Member/4/d/7/9/4d7926ed-8dcf-4227-ba32-a2fca408610a/profile.80x80.png'}
        ]},
        {name:'3x3 Škofja Loka', players:[
          {first:'Matevž',last:'Bertoncelj',age:26,rank:200,img:'https://assets.fiba3x3.com/images/Member/c/f/0/f/cf0f9f5e-9474-4f77-bd70-76a0079dc415/profile.80x80.png'},
          {first:'Tilen',last:'Malovcic',age:22,rank:200,img:null},
          {first:'Luka',last:'Trojanšek',age:27,rank:90,img:null},
          {first:'Urban',last:'Misson',age:21,rank:90,img:null}
        ]},
        {name:'Ali & prijatelji', players:[
          {first:'Lev',last:'Sekulič',age:19,rank:581,img:null},
          {first:'Tjaš',last:'Novak',age:19,rank:424,img:null},
          {first:'Matija',last:'Sušin',age:21,rank:165,img:null},
          {first:'Žiga',last:'Sušin',age:27,rank:35,img:null}
        ]},
        {name:'AŽ masažni studio', players:[
          {first:'Matej',last:'Čibej',age:24,rank:73790,img:'https://assets.fiba3x3.com/images/Member/8/2/6/3/82636691-7c8a-4ab2-b0d7-50893c1f280e/profile.80x80.png'},
          {first:'Domen',last:'Močnik',age:24,rank:70818,img:null},
          {first:'Matija',last:'Kalan',age:24,rank:11305,img:null},
          {first:'Alen',last:'Malovčič',age:23,rank:430,img:null}
        ]},
        {name:'Klančar Žerjavi', players:[
          {first:'Enej',last:'Geržel',age:19,rank:681,img:null},
          {first:'Aljaž',last:'Tavčar',age:24,rank:460,img:null},
          {first:'Tilen',last:'Kogoj',age:20,rank:360,img:null},
          {first:'Timon',last:'Bubnič',age:23,rank:340,img:'https://assets.fiba3x3.com/images/Member/6/b/3/2/6b328e95-a03c-449a-a170-d74e617fde8f/profile.80x80.png'}
        ]},
        {name:'Nomago', players:[
          {first:'Mark',last:'Hudobivnik',age:36,rank:934,img:'https://assets.fiba3x3.com/images/Member/2/c/f/0/2cf013dd-080a-4276-b7a3-9c2546b999af/profile.80x80.png'},
          {first:'Matic',last:'Hudobivnik',age:36,rank:783,img:'https://assets.fiba3x3.com/images/Member/3/7/e/e/37ee5050-5efe-4941-9d36-3c4cd4d130b0/profile.80x80.png'},
          {first:'Tim',last:'Vrbančič',age:36,rank:725,img:null},
          {first:'Luka',last:'Marković',age:25,rank:110,img:'https://assets.fiba3x3.com/images/Member/7/2/c/1/72c1fcd6-0216-4afa-be5b-264c49eb1a45/profile.80x80.png'}
        ]},
        {name:'Optika Sever', players:[
          {first:'Žiga',last:'Ferjančič',age:23,rank:368,img:null},
          {first:'Nejc',last:'Leben',age:26,rank:365,img:null},
          {first:'Luka',last:'Ferjancic',age:26,rank:362,img:null},
          {first:'Nal',last:'Jurak',age:24,rank:345,img:null}
        ]},
        {name:'RC SOBOTA 3X3', players:[
          {first:'Aljaž',last:'Sovič',age:22,rank:1713,img:null},
          {first:'Leon',last:'Zver',age:36,rank:1476,img:'https://assets.fiba3x3.com/images/Member/a/c/6/5/ac65308f-2598-4c80-86c8-e9c605c622ab/profile.80x80.png'},
          {first:'Aljaž',last:'Škof',age:24,rank:1475,img:null},
          {first:'Andraž',last:'Škof',age:24,rank:150,img:null}
        ]},
        {name:'Rehab studio 3x3', players:[
          {first:'David',last:'Kopitar',age:26,rank:578,img:null},
          {first:'Nejc',last:'Grajzar',age:25,rank:577,img:null},
          {first:'Jan',last:'Gršič',age:27,rank:290,img:'https://assets.fiba3x3.com/images/Member/c/9/0/3/c9031a9e-aa92-482c-b979-82325cc45cc2/profile.80x80.png'},
          {first:'Blaž',last:'Janežič',age:26,rank:180,img:'https://assets.fiba3x3.com/images/Member/d/9/7/0/d970afca-7cc6-4d41-9f94-2a1cbc2a05aa/profile.80x80.png'}
        ]},
        {name:'dLuft Lj - Center', players:[
          {first:'Nemanja',last:'Scekic',age:25,rank:410,img:'https://assets.fiba3x3.com/images/Member/6/5/0/6/6506b10d-3dd9-4142-88d9-1108c47cd02d/profile.80x80.png'},
          {first:'Gašper',last:'Jordan Rojko',age:30,rank:300,img:'https://assets.fiba3x3.com/images/Member/2/1/7/b/217b3227-a6e0-4094-901c-299f68fabd98/profile.80x80.png'},
          {first:'Jernej',last:'Ledl',age:29,rank:300,img:'https://assets.fiba3x3.com/images/Member/1/7/4/9/17497c72-335a-4c67-b50b-b078c12db134/profile.80x80.png'},
          {first:'Primož',last:'Škrlj',age:20,rank:300,img:null}
        ]},
      ],
      games: [
        {name:'Pool B game 1',round:'RR',group:'B',time:'15:40',home:'3x3 Fridro Koroška',hs:17,hw:true,away:'dLuft Lj - Center',as:13,aw:false},
        {name:'Pool B game 2',round:'RR',group:'B',time:'15:40',home:'Nomago',hs:null,hw:true,away:'Ali & prijatelji',as:null,aw:false},
        {name:'Pool A game 1',round:'RR',group:'A',time:'16:00',home:'AŽ masažni studio',hs:16,hw:false,away:'Klančar Žerjavi',as:17,aw:true},
        {name:'Pool C game 1',round:'RR',group:'C',time:'16:00',home:'RC SOBOTA 3X3',hs:22,hw:true,away:'3x3 Škofja Loka',as:9,aw:false},
        {name:'Pool C game 2',round:'RR',group:'C',time:'16:00',home:'3x3 FULLHAUS',hs:13,hw:false,away:'Rehab studio 3x3',as:14,aw:true},
        {name:'Pool B game 3',round:'RR',group:'B',time:'16:40',home:'dLuft Lj - Center',hs:null,hw:true,away:'Ali & prijatelji',as:null,aw:false},
        {name:'Pool B game 4',round:'RR',group:'B',time:'16:40',home:'3x3 Fridro Koroška',hs:21,hw:true,away:'Nomago',as:14,aw:false},
        {name:'Pool A game 2',round:'RR',group:'A',time:'17:00',home:'Optika Sever',hs:13,hw:false,away:'Klančar Žerjavi',as:18,aw:true},
        {name:'Pool C game 3',round:'RR',group:'C',time:'17:00',home:'3x3 Škofja Loka',hs:12,hw:false,away:'Rehab studio 3x3',as:18,aw:true},
        {name:'Pool A game 3',round:'RR',group:'A',time:'17:40',home:'AŽ masažni studio',hs:21,hw:true,away:'Optika Sever',as:18,aw:false},
        {name:'Pool C game 5',round:'RR',group:'C',time:'17:40',home:'3x3 FULLHAUS',hs:13,hw:false,away:'3x3 Škofja Loka',as:17,aw:true},
        {name:'Pool C game 4',round:'RR',group:'C',time:'17:00',home:'RC SOBOTA 3X3',hs:19,hw:true,away:'3x3 FULLHAUS',as:16,aw:false},
        {name:'Pool B game 5',round:'RR',group:'B',time:'17:20',home:'Nomago',hs:21,hw:true,away:'dLuft Lj - Center',as:9,aw:false},
        {name:'Pool B game 6',round:'RR',group:'B',time:'17:40',home:'Ali & prijatelji',hs:null,hw:false,away:'3x3 Fridro Koroška',as:null,aw:true},
        {name:'Pool C game 6',round:'RR',group:'C',time:'18:00',home:'Rehab studio 3x3',hs:15,hw:false,away:'RC SOBOTA 3X3',as:16,aw:true},
        {name:'Quarter-Final game 1',round:'L8',group:'',time:'18:20',home:'Klančar Žerjavi',hs:16,hw:false,away:'dLuft Lj - Center',as:21,aw:true},
        {name:'Quarter-Final game 2',round:'L8',group:'',time:'18:20',home:'Rehab studio 3x3',hs:21,hw:true,away:'Nomago',as:15,aw:false},
        {name:'Quarter-Final game 3',round:'L8',group:'',time:'18:40',home:'3x3 Fridro Koroška',hs:21,hw:true,away:'3x3 Škofja Loka',as:10,aw:false},
        {name:'Quarter-Final game 4',round:'L8',group:'',time:'18:40',home:'RC SOBOTA 3X3',hs:15,hw:false,away:'AŽ masažni studio',as:21,aw:true},
        {name:'Semi-Final game 1',round:'SF',group:'',time:'19:00',home:'dLuft Lj - Center',hs:21,hw:true,away:'Rehab studio 3x3',as:16,aw:false},
        {name:'Semi-Final game 2',round:'SF',group:'',time:'19:20',home:'3x3 Fridro Koroška',hs:18,hw:false,away:'AŽ masažni studio',as:20,aw:true},
        {name:'Final',round:'F',group:'',time:'19:50',home:'dLuft Lj - Center',hs:21,hw:true,away:'AŽ masažni studio',as:16,aw:false},
      ]
    },
    {
      name: 'Državc Vrhnika',
      eventId: '2683f287-8996-4d6b-b58c-176a29850250',
      categoryId: '7d31d477-43c8-4f14-a49b-11ab541a3dfc',
      date: '2026-06-06',   // sobota, 6. junij
      status: 'upcoming',
      teams: [
        {name:'AŽ masažni studio', players:[
          {first:'Domen',last:'Močnik',age:24,rank:70818,img:null},
          {first:'Matej',last:'Čibej',age:24,rank:73790,img:'https://assets.fiba3x3.com/images/Member/8/2/6/3/82636691-7c8a-4ab2-b0d7-50893c1f280e/profile.80x80.png?ck=637271236420000000'},
          {first:'Matic',last:'Lamut',age:23,rank:640,img:null},
          {first:'Matija',last:'Kalan',age:24,rank:11305,img:null}
        ]},
        {name:'SLO U23', players:[
          {first:'Jan',last:'Rizman',age:31,rank:0,img:'https://assets.fiba3x3.com/images/Member/a/a/a/c/aaac5843-6a64-47bd-b5a4-34202307ac71/profile.80x80.png?ck=636681532970000000'},
          {first:'Lon',last:'Ličan',age:21,rank:27950,img:null},
          {first:'Tadej',last:'Colnarič',age:20,rank:8060,img:null},
          {first:'Vito',last:'Bajazet',age:21,rank:19565,img:null}
        ]},
        {name:'Fullhaus', players:[
          {first:'Alen',last:'Džaferagić',age:18,rank:1045,img:null},
          {first:'David',last:'Strušnik',age:19,rank:1407,img:'https://assets.fiba3x3.com/images/Member/f/f/e/5/ffe57f69-36b3-49b0-b659-5764dcc537c0/profile.80x80.png?ck=638519817950000000'},
          {first:'Val',last:'Svenšek',age:22,rank:85,img:null},
          {first:'Žiga',last:'Pezdir',age:18,rank:1444,img:null}
        ]},
        {name:'Nomago', players:[
          {first:'Mark',last:'Hudobivnik',age:36,rank:934,img:'https://assets.fiba3x3.com/images/Member/2/c/f/0/2cf013dd-080a-4276-b7a3-9c2546b999af/profile.80x80.png?ck=638990704590000000'},
          {first:'Matic',last:'Hudobivnik',age:36,rank:783,img:'https://assets.fiba3x3.com/images/Member/3/7/e/e/37ee5050-5efe-4941-9d36-3c4cd4d130b0/profile.80x80.png?ck=638844463180000000'},
          {first:'Tim',last:'Vrbančič',age:36,rank:725,img:null}
        ]},
        {name:'Ljubljana Jug 3x3', players:[
          {first:'Luka',last:'Novak',age:36,rank:932,img:'https://assets.fiba3x3.com/images/Member/9/f/1/4/9f14c4a2-c80b-4c58-a60b-718fbcd63a02/profile.80x80.png?ck=638271665510000000'},
          {first:'Martin',last:'Mežan',age:32,rank:0,img:'https://assets.fiba3x3.com/images/Member/5/1/2/2/51225e7e-a6aa-4f24-b415-74173e5baa0b/profile.80x80.png?ck=636155030710000000'},
          {first:'Nik',last:'Urbanija',age:21,rank:162,img:null},
          {first:'Žiga',last:'Fifolt',age:32,rank:827,img:'https://assets.fiba3x3.com/images/Member/c/9/8/7/c987becb-0cde-4cf2-a16b-5da8cd787ac4/profile.80x80.png?ck=636155142700000000'}
        ]},
        {name:'3×3 Weclean Koroška', players:[
          {first:'Anej',last:'Lampret',age:19,rank:0,img:null},
          {first:'Gašper',last:'Popič',age:18,rank:461,img:'https://assets.fiba3x3.com/images/Member/c/3/2/1/c321d69f-ee2e-452d-a837-ec89e9f81644/profile.80x80.png?ck=638842313670000000'},
          {first:'Miha',last:'Zabev',age:18,rank:562,img:null},
          {first:'Nik',last:'Geč',age:19,rank:462,img:null}
        ]},
        {name:'Rehab studio 3x3', players:[
          {first:'Blaž',last:'Janežič',age:26,rank:180,img:'https://assets.fiba3x3.com/images/Member/d/9/7/0/d970afca-7cc6-4d41-9f94-2a1cbc2a05aa/profile.80x80.png?ck=638218153830000000'},
          {first:'David',last:'Kopitar',age:26,rank:578,img:null},
          {first:'Jan',last:'Gršič',age:27,rank:290,img:'https://assets.fiba3x3.com/images/Member/c/9/0/3/c9031a9e-aa92-482c-b979-82325cc45cc2/profile.80x80.png?ck=636155142220000000'},
          {first:'Nejc',last:'Grajzar',age:25,rank:577,img:null}
        ]},
        {name:'dLuft Lj - Center', players:[
          {first:'Gašper',last:'Jordan Rojko',age:30,rank:300,img:'https://assets.fiba3x3.com/images/Member/2/1/7/b/217b3227-a6e0-4094-901c-299f68fabd98/profile.80x80.png?ck=638007415360000000'},
          {first:'Leon',last:'Santelj',age:31,rank:0,img:null},
          {first:'Primož',last:'Škrlj',age:20,rank:300,img:null}
        ]}
      ]
    }
  ]
};

// Statične lastnosti lig. competitionId in faze se NE navajajo tukaj —
// odkrije jih resolveLeagueApi() iz KZS API za izbrano sezono, zato ob novi
// sezoni tu ni ničesar za posodabljati. 'teams' je le rezerva za prazen zaslon,
// preden se naložijo podatki (initUI ekipe sicer izpelje iz tekem). Seznami so
// iz sezone 2026/27 — do te sezone so bili lanski (Podčetrtek v 1. SKL).
const LEAGUES = {
  'liga1': {
    name: 'Liga OTP banka',
    short: '1. SKL',
    color: '#f97316',
    statsUrl: GITHUB_RAW + '/liga1_stats.json',
    teams: ['ECE Triglav Kranj','GGD Šenčur','Gorica','Hopsi Polzela','Kansai Helios Domžale','Krka','Perspektiva Ilirija','Rogaška','Šentjur','Thermana Laško'],
  },
  'liga2': {
    name: '2. SKL',
    short: '2. SKL',
    color: '#60a5fa',
    statsUrl: GITHUB_RAW + '/liga2_stats.json',
    teams: ['Branik','Celje','Grosuplje','Hidria','Ipros Vrhnika','Ježica','Konjice','LTH Castings','Leone Ajdovščina','Portorož','Slovan','Terme Olimia Podčetrtek'],
  },
  'liga3': {
    name: '3. SKL',
    short: '3. SKL',
    color: '#a855f7',
    // 3. SKL ni na FIBA LiveStats. Tekme imajo v KZS podatkih sicer zapisan
    // fibaLiveStatsUrl, a je nominalen — preverjeno 4.10.2026: feed vrne 403
    // za letosnje IN lanske tekme, liga3_pbp.json pa ima 0 tekem v obeh
    // sezonah. Zapisnike vnasajo samo v KZS. Brez te zastavice bi stran
    // ponujala zavihka PLAY-BY-PLAY in FIBA LIVE BOX, ki sta prazna.
    fiba: false,
    statsUrl: GITHUB_RAW + '/liga3_stats.json',
    teams: ['Armicafe Troti','Atlas Vojnik','Bistrica Kety Emmi','Cedevita Olimpija mladi',
            'Elektra Šoštanj','Hrastnik','Innoduler Koroška','Janče ECP Tactical','Kolpa',
            'Koper','Krvavec Meteor','Litija','Ljubljana','Mesarija Prunk Sežana','Miklavž',
            'Postojna','Stražišče Kranj','Tera Tolmin','Vrani Vransko','ŽKK Maribor'],
  },
};

let currentLeague = 'liga1';
function getLg() { return LEAGUES[currentLeague]; }

// ─── 2K OVR ligaška sidra (NASTAVLJIVO za naslednjo sezono) ───
// anchor = OVR povprečnega igralca lige (bElo 1500). 1. SKL referenca.
// spread = koliko bElo = 1 OVR točka. Večji spread → bolj strnjeno (nižji strop).
//   Nižje lige strnem, da zvezda 2.lige ne preseže vrha 1.lige.
// Spremeni te vrednosti, če se nivo lig spremeni.
const LEAGUE_OVR_CFG = {
  liga1: { anchor: 75, spread: 13 },  // razpon ~58-96
  liga2: { anchor: 66, spread: 20 },  // strnjeno, strop ~84
  liga3: { anchor: 57, spread: 19 }   // razpon ~47-70
};

const TEAM_COLORS = {
  'GGD Šenčur':'#3b82f6','Krka':'#10b981','Kansai Helios':'#f59e0b',
  'Laško':'#ef4444','Rogaška':'#a855f7',
  'Perspektiva Ilirija':'#ec4899','Ilirija':'#ec4899',
  'Šentjur':'#06b6d4','Terme Olimia Podčetrtek':'#f97316',
  'Hopsi Polzela':'#22c55e','Hopsi':'#22c55e','ECE Triglav Kranj':'#6366f1'
};
const TEAM_SHORT = {
  // 1. SKL
  'Krka':'KRK',
  'Perspektiva Ilirija':'ILI',
  'GGD Šenčur':'ŠEN',
  'Kansai Helios Domžale':'HEL',
  'ECE Triglav Kranj':'TRI',
  'Šentjur':'ŠNT',
  'Hopsi Polzela':'HOP',
  'Laško':'LAŠ',
  'Rogaška':'ROG',
  'Terme Olimia Podčetrtek':'POD',
  // 2. SKL
  'Plama Pur Ilirska Bistrica':'PLA',
  'Gorica':'GOR',
  'Portorož':'POR',
  'Voga Grosuplje':'VOG',
  'Ipros Vrhnika':'IPR',
  'LTH Castings':'LTH',
  'Celje':'CEL',
  'Slovan':'SLO',
  'Postojna':'PST',
  'Hidria':'HID',
  'Ljubljana':'LJU',
  'Ježica':'JEŽ',
  // 3. SKL Vzhod
  'Konjice':'KON',
  'Branik Maribor':'BRA',
  'Bistrica Kety Emmi':'BIS',
  'Innoduler Dravograd Koroška':'DRA',
  'Vojnik G7':'VOJ',
  'Elektra Šoštanj':'ELE',
  'Hrastnik':'HRA',
  'Vrani Vransko':'VRA',
  'Kovinarstvo Bučar Miklavž':'MIK',
  'Nazarje':'NAZ',
  // 3. SKL Zahod
  'Leone Ajdovščina':'LEO',
  'Armicafe Troti':'TRO',
  'Cedevita Olimpija mladi':'CEO',
  'Koper':'KOP',
  'Mesarija Prunk Sežana':'SEŽ',
  'Kolpa':'KOL',
  'Litija':'LIT',
  'Janče ECP Tactical':'JAN',
  'Gorenja vas':'GVA',
  'Tera Tolmin':'TOL',
};


const COMP_NAMES = {
  // 1. SKL
  608:'Liga OTP banka', 579:'Liga OTP banka', 524:'Liga OTP banka', 478:'Liga OTP banka',
  443:'Liga OTP banka', 410:'Liga OTP banka', 375:'Liga OTP banka',
  // 2. SKL
  609:'2. SKL', 581:'2. SKL', 522:'2. SKL', 480:'2. SKL',
  445:'2. SKL', 412:'2. SKL', 377:'2. SKL',
  // 3. SKL
  610:'3. SKL', 582:'3. SKL', 523:'3. SKL', 481:'3. SKL', 446:'3. SKL',
  // Pokal SLO
  613:'Pokal SLO', 584:'Pokal SLO', 527:'Pokal SLO', 484:'Pokal SLO', 449:'Pokal SLO',
};

const SEASON_NAMES = {
  13:'2012/13',14:'2013/14',15:'2014/15',16:'2015/16',17:'2016/17',
  18:'2017/18',19:'2018/19',20:'2019/20',21:'2020/21',22:'2021/22',
  23:'2022/23',24:'2023/24',25:'2024/25',26:'2025/26',
  27:'2026/27',28:'2027/28',29:'2028/29',30:'2029/30'
};

// ═══════════════════════════════════════════════════
// STATE
// ═══════════════════════════════════════════════════
let P = [];           // aggregated players [{...}]
let pbpData = {};     // matchId → pbp array
let liveScores = {};
let matchPage = -1;
let matchTab = 'rd';
let playoffPhaseFilter = null;  // matchId → {score1, score2, quarter, time, ticker:[]}
let allLeagueMatches = {}; // liga key → allMatches
let liveRefreshTimer = null;
let pbpLoaded = false;
let nerdView = 'clutch';
let nerdStats = null; // computed nerd stats cache
let allMatches = [];  // raw match list from API
let _uradnaLestvica = null;  // {faza: {ekipa: mesto}} — uradni vrstni red KZS
let matchStatsCache = {}; // matchId → stats
let playerGameLog = {}; // playerId → [{round, matchId, stats}]
let mode='tot', lMode='avg', lMin=5, sortCol=-1, sortDir=1, heatmap=false;
let min2T=2.0, min3T=1.0, minPM=0.8;
let selectedPlayers=[];
let _leaguePlayers=null, _tmAgg={};
let _eloRatings=null, _bEloRatings=null; // ELO + bElo cache (deklarirano zgodaj zaradi TDZ)
let _racePlayTimer=null; // race playback timer (zgodaj zaradi TDZ)

// Field indices for P array
const F={name:0,team:1,born:2,pid:3,T:4,MIN:5,fg2m:6,fg2a:7,fg3m:8,fg3a:9,ftm:10,fta:11,toc:12,nap:13,obr:14,pod:15,sto:16,izs:17,izg:18,pz:19,blk:20,pre:21,pm:22,efe:23,pip:24,fb:25,sc:26};

// ═══════════════════════════════════════════════════
// TEAM LOGOS (KZS) — uuid map + render helper
// ═══════════════════════════════════════════════════
const TEAM_LOGO_BASE = 'https://api.kzs.si/public/images/';
let _teamLogos = {}; // teamName -> uuid

function buildTeamLogoMap(){
  _teamLogos = {};
  (allMatches||[]).forEach(m=>{
    if(m.firstTeamName && m.firstTeamLogoUuid && !_teamLogos[m.firstTeamName])
      _teamLogos[m.firstTeamName] = m.firstTeamLogoUuid;
    if(m.secondTeamName && m.secondTeamLogoUuid && !_teamLogos[m.secondTeamName])
      _teamLogos[m.secondTeamName] = m.secondTeamLogoUuid;
  });
}

let _playerPhotos = {}; // playerId -> photoUuid
// Velja najnovejša fotografija. KZS ob zamenjavi slike dodeli nov UUID, starega
// pa izbriše (404). Prej je obveljala prva, zato je imelo 147 igralcev (npr.
// Dino Murić) na strani začetnice namesto slike. Sestav (rosters.json) je še
// novejši od zadnjega zapisnika, zato ima zadnjo besedo.
function buildPlayerPhotoMap(){
  _playerPhotos = {};
  const cas={};
  (allMatches||[]).forEach(m=>{cas[m.id]=m.dateTime||'';});
  Object.keys(matchStatsCache).sort((a,b)=>(cas[a]||'').localeCompare(cas[b]||'')).forEach(id=>{
    const md=matchStatsCache[id];
    if(!md)return;
    [md.firstTeam,md.secondTeam].forEach(side=>{
      (side?.playerStats||[]).forEach(ps=>{
        if(ps.playerId && ps.photoUuid) _playerPhotos[ps.playerId] = ps.photoUuid;
      });
    });
  });
  loadRosters().then(_fotoIzSestavov);
}
function _fotoIzSestavov(){
  Object.values((_ROSTERS&&_ROSTERS.leagues)||{}).forEach(L=>(L.teams||[]).forEach(t=>(t.players||[]).forEach(p=>{
    if(p.pid&&p.photo)_playerPhotos[p.pid]=p.photo;
  })));
}
// Lokalne slike v repo (prenesene z download_images.py) — iste domene, izvozljive na canvas
const LOCAL_IMG_BASE='data/images/';
function playerPhotoUuid(pid){return _playerPhotos[pid]||null;}
function teamLogoUuidByName(name){return _teamLogos[(name||'').split(' / ')[0]]||null;}
// Naslov za <img>: lastna kopija. Hitrejša in ostane tudi, ko KZS sliko izbriše.
// Če je še ni (nova slika, prenos teče na 6 ur), jo prevzame poslušalec spodaj.
function playerPhotoUrl(pid){
  const uuid=_playerPhotos[pid];
  return uuid ? LOCAL_IMG_BASE+uuid+'.png' : null;
}
// Lastne kopije ni -> KZS. Poslušalec teče v fazi zajema, zato ustavi dogodek,
// preden pride do onerror na sliki: ta bi takoj narisal začetnice ali piko,
// čeprav slika na KZS obstaja. Če ne uspe niti KZS, onerror opravi svoje.
document.addEventListener('error',e=>{
  const im=e.target;
  if(!im||im.tagName!=='IMG')return;
  const m=(im.getAttribute('src')||'').match(/^data\/images\/([0-9a-f-]{36})\.png$/);
  if(!m)return;
  e.stopImmediatePropagation();
  im.src=TEAM_LOGO_BASE+m[1];
},true);
// URL za canvas: poskusi lokalno (same-origin), sicer KZS
function playerPhotoLocal(pid){
  const uuid=_playerPhotos[pid];
  return uuid ? {local:LOCAL_IMG_BASE+uuid+'.png', remote:'https://api.kzs.si/public/images/'+uuid} : null;
}
function teamLogoLocal(name){
  const uuid=_teamLogos[(name||'').split(' / ')[0]];
  return uuid ? {local:LOCAL_IMG_BASE+uuid+'.png', remote:'https://api.kzs.si/public/images/'+uuid} : null;
}

// Igralec brez ozadja (data/izrezi, scripts/izrezi_igralce.py). Kjer izreza ni,
// _izrezNapaka pokaže izvirno fotografijo.
function playerCutoutUrl(pid){
  const uuid=_playerPhotos[pid];
  return uuid ? 'data/izrezi/'+uuid+'.webp' : null;
}
function playerCutoutLocal(pid){
  const u=playerCutoutUrl(pid);
  return u ? {local:u, remote:null} : null;
}
function _izrezNapaka(img,izvirnik){
  img.onerror=null;
  const ovoj=img.closest('.z-izrezom');
  if(ovoj)ovoj.classList.remove('z-izrezom');
  if(izvirnik){ img.className=img.dataset.fb||''; img.src=izvirnik; }
  else img.remove();
}
// Barva ekipe iz njenega logotipa (scripts/barve_ekip.py); TEAM_COLORS pozna le
// del klubov, ostali so bili oranžni.
// Naloži se takoj ob zagonu; nalaganje podatkov počaka nanjo (majhna datoteka),
// da prvi izris ni v napačnih barvah.
let _BARVE_EKIP={};
const _barveObljuba=fetch(GITHUB_RAW+'/barve_ekip.json',{cache:'no-cache'}).then(r=>r.ok?r.json():{})
  .then(d=>{_BARVE_EKIP=d||{};}).catch(()=>{});
function barvaEkipe(ime){
  const n=String(ime||'').split(' / ')[0].trim();
  return _BARVE_EKIP[n]||_BARVE_EKIP[normalizeTeamName(n)]||TEAM_COLORS[n]||'#f97316';
}

function teamLogoUrl(teamName){
  const uuid=_teamLogos[teamName];
  return uuid ? LOCAL_IMG_BASE+uuid+'.png' : null;
}

// Returns an <img> logo, or a colored dot fallback. size in px.
function _ppPhotoErr(img, initials, size){
  // Zamenja neuspelo foto s fallback inicialkami (brez ugnezdenih narekovajev)
  const d=document.createElement('div');
  d.className='pp-photo-fallback';
  if(size){d.style.width=size+'px';d.style.height=size+'px';}
  d.textContent=initials||'';
  if(img.parentElement){img.parentElement.replaceChild(d,img);}
}
function _logoFallback(img){
  // Zamenja neuspeli logo z barvno piko (brez problematičnega ugnezdenja narekovajev)
  const s=document.createElement('span');
  s.style.cssText=img.dataset.fb||'';
  img.parentNode&&img.parentNode.insertBefore(s,img.nextSibling);
  img.remove();
}
function teamLogoHtml(teamName, size=24, extraStyle=''){
  const url=teamLogoUrl(teamName);
  const tc=TEAM_COLORS[(teamName||'').split(' / ')[0]]||'#888';
  const fbStyle=`width:${size}px;height:${size}px;border-radius:50%;background:${tc};box-shadow:0 0 8px ${tc}66;flex-shrink:0;display:inline-block;${extraStyle}`;
  if(url){
    return `<img src="${url}" alt="" loading="lazy" style="width:${size}px;height:${size}px;object-fit:contain;flex-shrink:0;${extraStyle}" data-fb="${fbStyle.replace(/"/g,'&quot;')}" onerror="_logoFallback(this)">`;
  }
  return `<span style="${fbStyle}"></span>`;
}

// ═══════════════════════════════════════════════════
// PREMIUM UX UTILITIES — count-up, reveal, share
// ═══════════════════════════════════════════════════
// Animate a number from 0 → target. Respects decimals & suffix.
function countUp(el, target, opts={}){
  if(!el) return;
  const dur = opts.dur || 900;
  const dec = opts.dec ?? 0;
  const suf = opts.suf || '';
  const pre = opts.pre || '';
  if(matchMedia('(prefers-reduced-motion: reduce)').matches){
    el.textContent=pre+Number(target).toFixed(dec)+suf;
    return;
  }
  const startVal = opts.from ?? 0;
  const t0 = performance.now();
  const ease = t => 1 - Math.pow(1 - t, 3); // easeOutCubic
  function frame(now){
    const t = Math.min((now - t0)/dur, 1);
    const v = startVal + (target - startVal) * ease(t);
    el.textContent = pre + (dec>0 ? v.toFixed(dec) : Math.round(v)) + suf;
    if(t < 1) requestAnimationFrame(frame);
    else el.textContent = pre + (dec>0 ? Number(target).toFixed(dec) : Math.round(target)) + suf;
  }
  requestAnimationFrame(frame);
}

// Scan a container for [data-count] elements and animate them once visible.
function activateCounters(root){
  const els = (root||document).querySelectorAll('[data-count]:not([data-counted])');
  els.forEach(el=>{
    el.setAttribute('data-counted','1');
    const target = parseFloat(el.getAttribute('data-count'));
    const dec = parseInt(el.getAttribute('data-dec')||'0');
    const suf = el.getAttribute('data-suf')||'';
    const pre = el.getAttribute('data-pre')||'';
    if(isNaN(target)){ return; }
    countUp(el, target, {dec, suf, pre, dur: 800 + Math.random()*300});
  });
}

// Stagger-reveal direct children of a container (GSAP if present, else CSS).
// Zamik med elementi podamo kot --sd, animacijo pa odigra CSS (.stagger-in).
// Prej je to delal GSAP — 72 KB za eno samo animacijo.
function staggerReveal(container, sel='.lc, .nerd-card, .att-card, .mvp-card, .rec-card'){
  if(!container) return;
  const items = container.querySelectorAll(sel);
  if(!items.length) return;
  items.forEach((el,i)=>{
    el.classList.remove('stagger-in');
    // Zamik omejimo: pri 50 karticah bi zadnja cakala dve sekundi.
    el.style.setProperty('--sd', Math.min(i*40, 520)+'ms');
    void el.offsetWidth;            // znova sprozi animacijo ob ponovnem izrisu
    el.classList.add('stagger-in');
  });
}


// ═══════════════════════════════════════════════════
// API LOADING
// ═══════════════════════════════════════════════════
function setProgress(pct, msg) {
  document.getElementById('load-bar').style.width = pct + '%';
  if (msg) document.getElementById('load-detail').textContent = msg;
}

// ═══════════════════════════════════════
// PREDPOMNILNIK
// ═══════════════════════════════════════
// Podatkov ne hranimo več v localStorage (glej _loadAllData); stare zapise pobrišemo,
// ker so zasedali do 5 MB.
try{Object.keys(localStorage).filter(k=>/_(stats|pbp)_v\d/.test(k)).forEach(k=>localStorage.removeItem(k));}catch(e){}

// Prej je le pobrisal shranjene podatke in pokazal alert — strani ni
// osvezil in predpomnilnika (service worker) ni izpraznil. Na telefonu, kjer
// trde osvezitve ni, je to edini nacin za svezo stran.
async function cacheClear() {
  try{ if(window.caches){ const k=await caches.keys(); await Promise.all(k.map(x=>caches.delete(x))); } }catch(e){}
  toast('Osvežujem podatke …','↻');
  setTimeout(()=>location.reload(), 350);
}

async function selectCrossLeague(){
  const lo=document.getElementById('loading-overlay');
  const lt=document.getElementById('load-title');
  const ls_el=document.getElementById('load-sub');
  const lb=document.getElementById('load-bar');
  if(lo)lo.style.display='flex';
  if(lt)lt.innerHTML='<span style="color:#fbbf24">PRIMERJAVA LIG</span>';
  if(ls_el)ls_el.textContent='Nalagam vse tri lige...';
  if(lb)lb.style.width='10%';
  try{
    const [d1,d2,d3]=await Promise.all([
      fetch('data/liga1_stats.json').then(r=>r.json()),
      fetch('data/liga2_stats.json').then(r=>r.json()),
      fetch('data/liga3_stats.json').then(r=>r.json()),
    ]);
    if(lb)lb.style.width='90%';
    window.crossLeagueData={liga1:d1,liga2:d2,liga3:d3,
      names:['Liga OTP banka','2. SKL','3. SKL'],
      colors:['#f97316','#60a5fa','#a855f7']};
    setTimeout(()=>{
      if(lo)lo.style.display='none';
      const heroEl=document.getElementById('hero-overlay');
      if(heroEl)heroEl.style.display='none';
      // hdr/nav/content shown via showTab
      document.getElementById('hdr-title').innerHTML='PRIMERJAVA <span>LIG</span>';
      showTab('crossliga');
    },300);
  }catch(e){
    if(lo)lo.style.display='none';
    alert('Napaka: '+e.message);
  }
}

// Razlage metrik — enoten "?" namig
const METRIC_INFO = {
  belo: 'bElo je ocena moči igralca po sistemu Elo (kot v šahu). Igralec dobi ali izgubi točke glede na nastope; višji bElo pomeni boljšega igralca po tem modelu.',
  power: 'Power Ranking razvrsti ekipe po skupni moči — upošteva rezultate, formo in razmerje zmag, ne le mesto na lestvici.',
  efe: 'EFE (učinkovitost) je skupna ocena prispevka igralca: točke, skoki, asistence, ukradene žoge in bloki, zmanjšana za zgrešene mete in izgubljene žoge.',
  mvp: 'MVP indeks = Game Score na tekmo (točke, podaje, skoki, ukradene žoge in blokade, minus zgrešeni meti, izgube in osebne napake) × uspeh ekipe na tekmah, ki jih je igral: od −20 % pri samih porazih do +20 % pri samih zmagah.',
  napovedi: 'Napovedi ocenijo verjetnost izida prihodnjih tekem na podlagi moči ekip (bElo) in dosedanjih rezultatov.',
};
// ═══════════════════════════════════════════════════
// SLOVARCEK OZNAK
// ═══════════════════════════════════════════════════
// Razlage ze obstajajo na dveh mestih: COLS[].tip (24 stolpcev, z obrazcem in
// mejami) in METRIC_INFO (napredne ocene). Slovarcek jih samo zbere — ce se
// razlaga v tabeli popravi, se popravi tudi tu.
const GLOSS_SKUPINE = [
  {ime:'Osnovno',  kljuci:['T','MIN','TOČ','SK','NAP','OBR','POD','STO','IZG','PŽ','BLK']},
  {ime:'Met',      kljuci:['2T%','3T%','MET%','PM%','TS%']},
  {ime:'Napredno', kljuci:['EFE','PER','USG%','A/T','+/−','PiP','FB']},
];
// Oznake, ki jih v COLS ni, ker ne nastopajo kot stolpec.
const GLOSS_DODATNO = [
  {lbl:'bElo',  kljuc:'belo'},
  {lbl:'Power', kljuc:'power'},
  {lbl:'MVP',   kljuc:'mvp'},
  {lbl:'Napovedi', kljuc:'napovedi'},
];

function renderGlossary(){
  const poLbl = {};
  (typeof COLS!=='undefined'?COLS:[]).forEach(c=>{ if(c.tip) poLbl[c.lbl]=c.tip; });
  const esc = t=>String(t).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');

  const vnos = (lbl, tip)=>{
    // Namigi so oblike "LBL — Ime\nObrazec\nMeje". Prva vrstica je naslov,
    // ostalo pojasnilo; kratki namigi (npr. "Minute") imajo samo eno vrstico.
    const vrstice = String(tip).split('\n').map(x=>x.trim()).filter(Boolean);
    let naslov = vrstice[0]||'';
    // Oznako pred pomisljajem odrezemo SAMO, ce je res ta oznaka ("EFE — ...").
    // Besedila v METRIC_INFO so prosta proza in imajo pomisljaj sredi stavka;
    // slepo rezanje je stavek pri Power in MVP prerezalo na pol.
    const dash = naslov.indexOf('—');
    if(dash>0 && naslov.slice(0,dash).trim().toLowerCase()===String(lbl).toLowerCase()){
      naslov = naslov.slice(dash+1).trim();
    }
    const ostalo = vrstice.slice(1);
    return `<div class="gloss-item">
      <div class="gloss-k">${esc(lbl)}</div>
      <div class="gloss-v">
        <div class="gloss-n">${esc(naslov)}</div>
        ${ostalo.map(r=>`<div class="gloss-d">${esc(r)}</div>`).join('')}
      </div>
    </div>`;
  };

  let html='';
  GLOSS_SKUPINE.forEach(g=>{
    const vnosi = g.kljuci.filter(k=>poLbl[k]).map(k=>vnos(k, poLbl[k])).join('');
    if(vnosi) html += `<div class="gloss-grp">${g.ime}</div>${vnosi}`;
  });
  const nap = GLOSS_DODATNO.filter(d=>METRIC_INFO[d.kljuc])
    .map(d=>vnos(d.lbl, METRIC_INFO[d.kljuc])).join('');
  if(nap) html += `<div class="gloss-grp">Ocene in modeli</div>${nap}`;

  html += `<div class="gloss-foot">Podatki so uradni, s KZS. Ocene (bElo, Power, MVP, napovedi) so lastni izračuni te strani in niso uradne lestvice.</div>`;
  return html;
}

// ═══ GIBANJE: View Transitions ═══
// Brskalnik posname sliko strani pred spremembo in po njej ter ju animira
// (CSS: ::view-transition-*). Kjer API ni na voljo ali ima uporabnik vklopljeno
// zmanjsano gibanje, se sprememba zgodi takoj — kot prej.
// POZOR: posodobi() tece ASINHRONO (ob naslednjem okvirju), zato tega ne
// uporabljamo tam, kjer koda za klicem pricakuje ze spremenjen DOM.
var _vtStevec = 0;   // var: funkcije se lahko poklicejo pred to vrstico
function _vtOk(){
  return !!document.startViewTransition
    && !matchMedia('(prefers-reduced-motion: reduce)').matches
    && document.visibilityState === 'visible';
}
function _vt(vrsta, posodobi){
  if(!_vtOk()){ posodobi(); return null; }
  const html = document.documentElement, moj = ++_vtStevec;
  html.dataset.vt = vrsta;
  let t;
  try{ t = document.startViewTransition(posodobi); }
  catch(e){ delete html.dataset.vt; posodobi(); return null; }
  // Preskocen prehod (prekine ga novejsi, zavihek je skrit) zavrne `ready` —
  // to ni napaka, sprememba se zgodi vseeno. Brez catch bi to pisalo v konzolo.
  t.ready.catch(()=>{});
  // Novejsi prehod prekine starejsega; oznako pobrise le zadnji.
  t.finished.catch(()=>{}).finally(()=>{ if(_vtStevec===moj) delete html.dataset.vt; });
  return t;
}
// Modali: odpiranje sproži CSS (.ov-anim), zapiranje pa View Transition, ker
// element z display:none ne more odigrati izhodne animacije.
// Stevec preprecuje, da bi zapiranje, ki se caka na okvir, skrilo modal, ki ga
// je vmes ze nekdo znova odprl (npr. klik na drugo tekmo).
function pokaziOverlay(el, display){
  if(typeof el==='string') el=document.getElementById(el);
  if(!el) return;
  el._ovTok = (el._ovTok||0) + 1;
  el.style.display = display || 'flex';
}
function skrijOverlay(el){
  if(typeof el==='string') el=document.getElementById(el);
  if(!el) return;
  const moj = el._ovTok = (el._ovTok||0) + 1;
  const skrij = ()=>{ if(el._ovTok===moj) el.style.display='none'; };
  if(getComputedStyle(el).display==='none' || !_vtOk()){ skrij(); return; }
  const panel = el.firstElementChild;
  if(panel){
    panel.style.setProperty('view-transition-name','vt-'+el.id);
    panel.style.setProperty('view-transition-class','ovp');
  }
  const t = _vt('modal', skrij);
  const pocisti = ()=>{ if(panel){ panel.style.removeProperty('view-transition-name'); panel.style.removeProperty('view-transition-class'); } };
  if(t) t.finished.catch(()=>{}).finally(pocisti); else pocisti();
}

// Nalaganje se razblini, vsebina pride od spodaj. Isti stevec kot pri modalih:
// ce se med cakanjem zacne novo nalaganje (menjava lige), ga ne skrijemo.
function _skrijNalaganje(){
  const lo=document.getElementById('loading-overlay');
  if(!lo||getComputedStyle(lo).display==='none')return;
  const moj = lo._ovTok = (lo._ovTok||0) + 1;
  _vt('nalozeno', ()=>{ if(lo._ovTok===moj) lo.style.display='none'; });
}

function openGlossary(){
  const ov=document.getElementById('gloss-overlay');
  const body=document.getElementById('gloss-body');
  if(!ov||!body)return;
  body.innerHTML=renderGlossary();
  pokaziOverlay(ov);
  document.body.style.overflow='hidden';
  gcEvent('slovarcek','Slovarček oznak');
}
function closeGlossary(){
  const ov=document.getElementById('gloss-overlay');
  skrijOverlay(ov);
  document.body.style.overflow='';
}

function infoTip(key){
  const txt = METRIC_INFO[key];
  if(!txt) return '';
  const safe = txt.replace(/"/g,'&quot;');
  return `<span class="info-tip" tabindex="0" onclick="event.stopPropagation();this.classList.toggle('open')" data-tip="${safe}">?</span>`;
}

function enterApp(){
  // Razmerje med ogledi strani in tem dogodkom pove, koliko ljudi obstane
  // na vstopni strani in nikoli ne pride do podatkov.
  gcEvent('vstop', 'Vstop v aplikacijo');
  // Glavni vstop — naloži 1. SKL, ostali dve se preloadata v ozadju
  selectLeague('liga1');
  // Pojavno okno "Dobrodošli!" je odpadlo: prikazalo se je 1,8 s PO vstopu,
  // torej cez ze nalozeno vsebino, pokazalo se je enkrat v zivljenju in brez
  // poti nazaj, razlozilo pa je tri stvari od petindvajsetih zavihkov.
  // Kaj je na strani, zdaj pise na vstopnem zaslonu, preden karkoli klikneš.
}

function selectLeague(lg) {
  gcEvent('liga/'+lg, 'Liga: '+lg);
  _routeWrite([lg, 'pregled']);
  currentLeague = lg;
  SKL.reset();
  _eloRatings = null;
  const l = getLg();
  // Update loading title
  let loadHtml = 'LIGA <span style="color:var(--acc)">OTP BANKA</span>';
  if(l.short === '2. SKL') loadHtml = '2. <span style="color:var(--blue)">SKL</span>';
  if(l.short === '3. SKL') loadHtml = '3. <span style="color:#a855f7">SKL</span>';
  document.getElementById('load-title').innerHTML = loadHtml;
  // Update header
  updateHeader();
  // ⚡ Hitri Pregled: naloži majhen pregled.json in prikaži dashboard takoj.
  // Polni _stats.json (z matchStats) se naloži v loadAllData() v ozadju.
  tryFastPregled(lg);
  loadAllData();
  initSeasonSelector();
}

// ⚡ Naloži data/{lg}_pregled.json (majhen, agregirani igralci) → izriše Pregled v <1s.
// Če ne uspe (datoteka še ne obstaja / offline), tiho preskoči — loadAllData prevzame.
let _fastPregledDone=false;
let _fastTece=null;
async function tryFastPregled(lg){
  const requestedSeason=_currentSeason;
  if(_fastPregledDone||_fastTece===lg+'/'+_currentSeason)return;
  if(P.length)return;                   // podatki že tu (cache) — ni potrebe
  _fastTece=lg+'/'+_currentSeason;
  try{
    // Arhivske sezone imajo svoj pregled (…_pregled_s26.json); če ga ni, tiho odnehamo.
    const [r]=await Promise.all([fetch(seasonFileUrl(lg+'_pregled'),{cache:'no-cache'}),_barveObljuba]);
    if(!r.ok)return;
    const d=await r.json();
    if(currentLeague!==lg||_currentSeason!==requestedSeason||!d.players?.length)return;
    if(P.length)return; // medtem se je naložil polni dataset — ne prepiši
    // Napolni globale v ISTEM formatu kot aggregatePlayers()
    P=d.players.map(p=>[
      p.name,p.team,p.born,p.pid,p.T,Math.round(p.MIN*10)/10,
      p.fg2m,p.fg2a,p.fg3m,p.fg3a,p.ftm,p.fta,
      p.toc,p.nap,p.obr,p.pod,p.sto,p.izs,p.izg,p.pz,
      p.blk,p.pre,p.pm,p.efe,p.pip,p.fb,p.sc
    ]);
    allMatches=d.matches||[];
    _uradnaLestvica=d.uradnaLestvica||null;
    playerGameLog=d.gamelog||{};
    buildTeamLogoMap();
    Object.keys(playerGameLog).forEach(pid=>playerGameLog[pid].sort((a,b)=>a.round-b.round));
    _leaguePlayers=null; _tmAgg={}; _eloRatings=null; _bEloRatings=null;
    // Prikaži Pregled takoj
    _fastPregledDone=true;
    // Pregled je privzeti vstopni tab — aktiviraj ga, če uporabnik še ni nikamor kliknil
    if(!window._firstTabShown){
      window._firstTabShown=true;
      try{ showTabDirect('pregled'); }catch(e){ renderPregled(); }
    } else if(document.getElementById('tab-pregled')?.classList.contains('active')){
      renderPregled();
    }
    // skrij loading overlay (Pregled je viden; ostalo se dograjuje v ozadju)
    const lo=document.getElementById('loading-overlay');
    if(lo)lo.style.display='none';
  }catch(e){/* tiho — loadAllData prevzame */}
}

function updateHeader() {
  const l = getLg();
  const title = document.getElementById('hdr-title');
  if (title) title.textContent=l.name;
  document.getElementById('sk-league').value=currentLeague;
  const badge = document.getElementById('league-badge');
  if (badge) {
    badge.textContent = l.name;
    badge.style.background = l.color;
  }
  Object.keys(LEAGUES).forEach(k => {
    const btn = document.getElementById('lg-btn-' + k);
    if (btn) btn.classList.toggle('active', k === currentLeague);
  });
}

// ═══ SEZONE — arhiv + preklop ═══
async function initSeasonSelector(){
  const seasons=await loadSeasonsManifest();
  refreshSeasonLabels();   // manifest lahko premakne trenutno sezono naprej
  const ids=Object.keys(seasons).map(Number);
  // Vedno vključi trenutno sezono
  if(!ids.includes(SEASON_ID))ids.push(SEASON_ID);
  ids.sort((a,b)=>b-a); // najnovejša najprej
  const sel=document.getElementById('season-select');
  if(!sel)return;
  // Pokaži selektor samo če je več kot ena sezona
  if(ids.length<=1){sel.style.display='none';return;}
  // Na telefonu izpustimo "(aktualna)": izbirnik je tam ozek in napis se je
  // odrezal sredi besede ("2026/27 (akt"). Letnica je podatek, pripis okras.
  const ozko = window.innerWidth <= 640;
  sel.innerHTML=ids.map(id=>{
    const label=SEASON_NAMES[id]||('Sezona '+id);
    const isCur=id===SEASON_ID;
    return `<option value="${id}" ${id===_currentSeason?'selected':''}>${label}${isCur&&!ozko?' (aktualna)':''}</option>`;
  }).join('');
  sel.style.display='';
}

// ═══ MEDSEZONSKA PRIMERJAVA ═══
// Naloži (in predpomni) statistike poljubne sezone za dano ligo, brez motenja trenutnega stanja.
const _seasonDataCache={};
async function loadSeasonData(leagueKey, seasonId){
  const ck=leagueKey+'_s'+seasonId;
  if(_seasonDataCache[ck])return _seasonDataCache[ck];
  try{
    const resp=await fetch(seasonStatsUrl(leagueKey,seasonId)+'?t='+Date.now());
    if(!resp.ok)return null;
    const data=await resp.json();
    const msc={};
    Object.entries(data.matchStats||{}).forEach(([id,st])=>{msc[parseInt(id)]=st;});
    const result={allMatches:data.allMatches||[],matchStats:msc};
    _seasonDataCache[ck]=result;
    return result;
  }catch(e){return null;}
}

// Agregira igralca (po imenu) v dani sezoni → povprečja na tekmo
function aggregatePlayerInSeason(seasonData, playerName){
  if(!seasonData)return null;
  const valid=new Set(seasonData.allMatches.map(m=>m.id));
  let g=0,toc=0,reb=0,ast=0,efe=0,min=0,sto=0,blk=0,team='';
  Object.values(seasonData.matchStats).forEach(ms=>{
    if(!ms||!valid.has(ms.matchId))return;
    [ms.firstTeam,ms.secondTeam].forEach(side=>{
      if(!side?.playerStats)return;
      side.playerStats.forEach(ps=>{
        if(!ps.played)return;
        const nm=((ps.matchTeamPlayerFirstname||'').trim()+' '+(ps.matchTeamPlayerLastname||'').trim()).trim();
        if(nm!==playerName)return;
        g++;toc+=ps.points||0;
        reb+=(ps.offensiveRebounds||0)+(ps.defensiveRebounds||0);
        ast+=ps.assists||0;efe+=ps.efficiencyCustom||ps.efficiency||0;
        min+=ps.minutes||0;sto+=ps.steals||0;blk+=ps.blocks||0;
        team=normalizeTeamName(side.teamName);
      });
    });
  });
  if(!g)return null;
  return {games:g,team,pts:toc/g,reb:reb/g,ast:ast/g,efe:efe/g,min:min/g,sto:sto/g,blk:blk/g};
}

async function switchSeason(seasonId){
  if(seasonId===_currentSeason)return;
  _currentSeason=seasonId;
  _seasonSwitched=true;
  SKL.reset();
  // Reset stanje (kot pri switchLeague)
  P=[];allMatches=[];_uradnaLestvica=null;matchStatsCache={};pbpData={};
  pbpLoaded=false;nerdStats=null;_leaguePlayers=null;_tmAgg={};
  _eloRatings=null;_bEloRatings=null;playerGameLog={};_leagueFullStats=null;
  sortCol=-1;
  // Moduli z lastnim predpomnilnikom — zavrzi, da se naložijo za izbrano sezono.
  // POZOR: _*_AGES praznimo NA MESTU — BOX_CFG hrani referenco nanje (A:_HR_AGES),
  // zato bi jih zamenjava novega objekta pustila kazati na stare podatke.
  const _clear=o=>{Object.keys(o).forEach(k=>delete o[k]);};
  _fastPregledDone=false;
  _ML_MANIFEST=null;_clear(_ML_AGES);
  _HR_MANIFEST=null;_clear(_HR_AGES);
  _SRB_MANIFEST=null;_clear(_SRB_AGES);
  _BG_MANIFEST=null;_clear(_BG_AGES);
  _t3Loaded=false;
  pokaziOverlay('loading-overlay');
  document.getElementById('load-bar').style.width='0%';
  const sname=seasonLabel(seasonId);
  refreshSeasonLabels();
  document.getElementById('load-detail').textContent='Nalagam sezono '+sname+'...';
  await loadAllData();
  showTabDirect('pregled');
  _routeWrite([currentLeague,'pregled']);
  window.scrollTo(0,0);
  try{toast('Sezona '+sname,'📅');}catch(e){}
}

async function switchLeague(lg) {
  if (currentLeague === lg) return;
  // Preklop iz glave strani — pogostejsa pot kot selectLeague() z vstopne
  // strani, in edina, po kateri se pride do 3x3.
  gcEvent('liga/'+lg, 'Liga: '+lg);
  // ── 3x3 je arhitekturno drugačen: lasten pogled, ne 5-na-5 nalaganje ──
  if (lg === '3x3') {
    currentLeague = '3x3';
    document.querySelectorAll('.tb').forEach(b=>b.classList.remove('active'));
    document.getElementById('lg-btn-3x3')?.classList.add('active');
    show3x3();
    return;
  }
  // Če preklapljamo IZ 3x3 nazaj na ligo, obnovi 5-na-5 navigacijo
  const from3x3 = (currentLeague === '3x3');
  if(from3x3){const nav=document.querySelector('nav.nav');if(nav)nav.style.display='';}
  currentLeague = lg;
  SKL.reset();
  const l = getLg();
  // Update UI
  updateHeader();
  // Reset state
  P = []; allMatches = []; _uradnaLestvica = null; matchStatsCache = {}; pbpData = {};
  pbpLoaded = false; nerdStats = null; _leaguePlayers = null; _tmAgg = {};
  _eloRatings = null; _bEloRatings = null; playerGameLog = {}; _leagueFullStats=null;
  sortCol = -1;
  // Show loading and reload
  pokaziOverlay('loading-overlay');
  document.getElementById('load-bar').style.width = '0%';
  document.getElementById('load-detail').textContent = 'Nalagam ' + l.name + '...';
  await loadAllData();
  showTabDirect('pregled');
  _routeWrite([currentLeague,'pregled']);
  window.scrollTo(0,0);
}

function showTabDirect(t) {
  if(!_routeRestoring) gcEvent('zavihek/' + t, 'Zavihek: ' + t);
  document.querySelectorAll('.tab').forEach(e => e.classList.remove('active'));
  document.querySelectorAll('.nb').forEach(e => e.classList.remove('active'));
  document.getElementById('tab-' + t).classList.add('active');
  const btn = [...document.querySelectorAll('.nb')].find(b => b.onclick?.toString().includes("'" + t + "'"));
  if (btn) btn.classList.add('active');
  moveNavIndicatorSoon();
  SKL.nav(t);
  Tehnicne.context(t);
  if (t === 'ekipe') renderTeam();
  if (t === 'pregled') {renderPregled();Court.league();}
}

// ── BACKGROUND PRELOAD — tiho naloži ostali dve ligi v cache za hipno preklapljanje ──
let _preloadStarted=false;
async function preloadOtherLeagues(){
  if(_preloadStarted)return;
  if(_currentSeason!==SEASON_ID)return; // preload samo za aktualno sezono
  // na telefonu ne porabljamo prenosa za lige, ki jih obiskovalec morda ne odpre
  if(navigator.connection?.saveData||matchMedia('(max-width:640px)').matches)return;
  _preloadStarted=true;
  // Počakaj malo, da prva liga in UI nista motena
  await new Promise(r=>setTimeout(r,2500));
  for(const [key,lg] of Object.entries(LEAGUES)){
    if(key===currentLeague)continue;
    // Že v cache? Preskoči.
    // samo ogrejemo predpomnilnik brskalnika; preklop lige je potem takojšen
    try{ await fetch(lg.statsUrl,{cache:'no-cache'}); }catch(e){/* tiho */}
    // Pavza med ligami, da ne zasede pasovne širine naenkrat
    await new Promise(r=>setTimeout(r,1500));
  }
}

// Ob vstopu po povezavi jo pokličeta routeBoot in _routeApply skoraj hkrati:
// vsak obisk je statistiko prenesel dvakrat. Isto nalaganje si zdaj delita.
let _nalaganje=null;
function loadAllData(){
  const k=currentLeague+'/'+_currentSeason;
  if(_nalaganje&&_nalaganje.k===k)return _nalaganje.p;
  const selectors=document.querySelectorAll('#sk-league,#season-select');
  selectors.forEach(s=>s.disabled=true);
  const p=_loadAllData().finally(()=>{
    if(_nalaganje?.p!==p)return;
    _nalaganje=null;
    selectors.forEach(s=>s.disabled=false);
  });
  _nalaganje={k,p};
  return p;
}
async function _loadAllData() {
  window._fullDataLoaded = false;
  try {
    await _barveObljuba;
    pokaziOverlay('loading-overlay');
    setProgress(0, 'Pripravljam...');
    // Skeleton v glavni tabeli (občutek hitrosti)
    const stEl=document.getElementById('st');
    if(stEl)stEl.innerHTML='<tbody>'+skeletonRows(10)+'</tbody>';
    // ── 1. GitHub (hitro, pre-fetchano) ──
    // Brez lastnega predpomnilnika: no-cache vpraša strežnik, ali je datoteka nova,
    // in če ni, jo vzame iz predpomnilnika brskalnika (odgovor 304 brez vsebine).
    // Prej je šlo vse v localStorage: 1,4-2,3 MB na ligo, kvota je 5 MB, ob polni
    // kvoti pa je localStorage.clear() izbrisal tudi temo in shranjene izbire.
    setProgress(10, 'Nalagam iz GitHub...');
    try {
      const ghRes = await fetch(seasonStatsUrl(currentLeague, _currentSeason), {cache:'no-cache'});
      if (ghRes.ok) {
        const ghData = await ghRes.json();
        const ghAge = Date.now() - new Date(ghData.updatedAt).getTime();
        // Arhivska sezona se ne spreminja: njena starost ni razlog za nalaganje
        // z API-ja (prej več sto klicev iz brskalnika ob vsakem preklopu).
        if (ghAge < GITHUB_MAX_AGE || _currentSeason !== SEASON_ID) {
          setProgress(80, 'GitHub podatki (' + Math.round(ghAge/60000) + ' min stari)...');
          allMatches = ghData.allMatches;
          _uradnaLestvica = ghData.uradnaLestvica||null;
          // Convert matchStats format from GitHub
          Object.entries(ghData.matchStats || {}).forEach(([id, stats]) => {
            matchStatsCache[parseInt(id)] = stats;
          });
          setProgress(96, 'Agregiram...');
          aggregatePlayers('all'); initUI();
          setProgress(100, 'GitHub (' + Math.round(ghAge/60000) + ' min)');
          setTimeout(_skrijNalaganje, 300);
          initWebSocket();
          startLiveRefresh();
          preloadOtherLeagues();
          return;
        }
        console.log('GitHub data too old (' + Math.round(ghAge/3600000) + 'h), fetching fresh...');
      }
    } catch(ghErr) {
      console.log('GitHub fetch failed, falling back to API:', ghErr.message);
    }

    // ── 3. Fallback: direktni API ──
    setProgress(15, 'Nalagam iz API...');
    // Fetch matches
    setProgress(16, 'Nalagam tekme...');
    // competitionId in faze odkrijemo iz API-ja za IZBRANO sezono — brez trdo
    // kodiranih ID-jev, ki bi jih bilo treba vsako sezono ročno menjati.
    const api = await resolveLeagueApi(currentLeague, _currentSeason);
    if(!api) throw new Error('Ne najdem tekmovanja '+getLg().name+' za sezono '+_currentSeason);
    const lgId = api.id;
    let allItems = [];

    // Po fazah. POZOR: KZS ignorira &page (vsaka stran vrne isti sveženj) —
    // delujoč parameter je &offset; &limit sprejme tudi vrednosti nad 200.
    // Skupine (3. SKL Vzhod/Zahod) beremo iz podatkov tekme, ne iz filtra,
    // ker je &competitionPhaseGroupId ponekod tiho ignoriran.
    const LIM = 1000;
    const units = api.phases.length ? api.phases.map(p=>p.id) : [null];
    for(let i=0; i<units.length; i++){
      const pid = units[i];
      let offset = 0;
      for(let guard=0; guard<50; guard++){
        let u = `${API}/matches/?competitionId=${lgId}&seasonId=${_currentSeason}&limit=${LIM}&offset=${offset}`;
        if(pid) u += `&competitionPhaseId=${pid}`;
        const data = await (await fetch(u)).json();
        const items = data.data?.items || [];
        if(!items.length) break;
        allItems = allItems.concat(items);
        if(items.length < LIM) break;
        offset += LIM;
      }
      setProgress(16 + Math.round((i+1)/units.length*10), `Nalagam tekme... faza ${i+1}/${units.length}`);
    }

    // Deduplicate by match ID + odstrani tekme drugih tekmovanj.
    // Filter po competitionId nadomešča nekdanje sezname ekip po ligah.
    const seen = new Set();
    allItems = allItems.filter(m => { if(seen.has(m.id)) return false; seen.add(m.id); return true; })
                       .filter(m => (m.competitions||[]).some(c => c.competitionId === lgId));
    allMatches = allItems.sort((a,b) => a.round - b.round || new Date(a.dateTime) - new Date(b.dateTime) || a.id - b.id);
    console.log(`${getLg().name}: ${allMatches.length} tekem naloženih`);

    const finished = allMatches.filter(m => m.status === 'FINISHED');
    setProgress(20, `${allMatches.length} tekem, ${finished.length} odigranih...`);

    const batchSize = 8;
    for (let i = 0; i < finished.length; i += batchSize) {
      const batch = finished.slice(i, i + batchSize);
      await Promise.all(batch.map(async m => {
        try {
          const r = await fetch(`${API}/matches/${m.id}/stats`);
          const d = await r.json();
          matchStatsCache[m.id] = d.data;
        } catch(e) {}
      }));
      const pct = 20 + Math.round((i + batchSize) / finished.length * 70);
      setProgress(Math.min(pct,90), `Statistika... ${Math.min(i+batchSize, finished.length)}/${finished.length}`);
    }

    setProgress(96, 'Agregiram...');
    aggregatePlayers('all'); initUI();
    setProgress(100, 'Naloženo iz API');
    setTimeout(_skrijNalaganje, 400);
    initWebSocket();
    startLiveRefresh();
    preloadOtherLeagues();

  } catch(e) {
    document.getElementById('load-detail').textContent = 'Napaka: ' + e.message;
  }
}

function getPhaseMatchIds(phaseFilter) {
  if(!phaseFilter || phaseFilter === 'all') return null; // null = all
  const playoffPhases = ['Osmina finala','Četrtfinale','Polfinale','Finale','Zaključni turnir'];
  return new Set(
    allMatches
      .filter(m => {
        const phaseName = m.competitions?.[0]?.competitionPhaseName || '';
        if(phaseFilter === 'playoff') return playoffPhases.includes(phaseName);
        return phaseName === phaseFilter;
      })
      .map(m => m.id)
  );
}

let _playerPhase='all';
function aggregatePlayers(phaseFilter) {
  _playerPhase=phaseFilter||'all';
  const byPid = {}; // playerId_teamId → stats

  const phaseMatchIds = getPhaseMatchIds(phaseFilter);
  const validMatchIds = new Set(allMatches.map(m => m.id));
  Object.values(matchStatsCache).forEach(matchData => {
    if (!matchData) return;
    // Izloči "sirote" — stats tekem, ki niso v uradnem seznamu (npr. ženske ekipe iz drugega vira)
    if (!validMatchIds.has(matchData.matchId)) return;
    if (phaseMatchIds && !phaseMatchIds.has(matchData.matchId)) return;
    const round = allMatches.find(m => m.id === matchData.matchId)?.round || 0;

    [matchData.firstTeam, matchData.secondTeam].forEach(teamData => {
      if (!teamData?.playerStats) return;
      const teamName = normalizeTeamName(teamData.teamName);

      teamData.playerStats.forEach(ps => {
        // Tekma šteje, če je igralec igral — tako šteje tudi KZS. Prej je izpadel,
        // kdor ni imel ne točk ne minut: v 3. SKL (brez minut) vsak, ki ni zadel.
        // Stran je tam 108 igralcem štela premalo tekem (z njimi osebnih napak in
        // prostih metov), 21 igralcev pa sploh ni imela.
        if (!ps.played) return;
        const key = ps.playerId + '_' + teamName;

        if (!byPid[key]) {
          byPid[key] = {
            name: ps.matchTeamPlayerFirstname.trim() + ' ' + ps.matchTeamPlayerLastname,
            team: teamName,
            born: parseInt(ps.matchTeamPlayerYearOfBirth) || 0,
            pid: ps.playerId,
            T:0, MIN:0, fg2m:0, fg2a:0, fg3m:0, fg3a:0, ftm:0, fta:0,
            toc:0, nap:0, obr:0, pod:0, sto:0, izs:0, izg:0, pz:0,
            blk:0, pre:0, pm:0, efe:0, pip:0, fb:0, sc:0
          };
        }
        const p = byPid[key];
        p.T++; p.MIN += ps.minutes;
        p.fg2m += ps.twoPM; p.fg2a += ps.twoPA;
        p.fg3m += ps.threePM; p.fg3a += ps.threePA;
        p.ftm += ps.fTM; p.fta += ps.fTA;
        p.toc += ps.points;
        p.nap += ps.offensiveRebounds; p.obr += ps.defensiveRebounds;
        p.pod += ps.assists; p.sto += ps.steals;
        p.izg += ps.turnovers; p.pz += ps.foulCommited;
        p.blk += ps.blocksInFavor; p.pre += ps.blocksAgainst;
        p.pm += ps.plusMinus;
        p.efe += (ps.efficiencyCustom || ps.efficiency || 0);
        p.pip += (ps.pointsInThePaint || 0);
        p.fb += (ps.pointsFastBreak || 0);
        p.sc += (ps.pointsSecondChance || 0);
        // IZS = foulReceived
        p.izs += ps.foulReceived;

        // Game log for trend — deduplicate by matchId
        if (!playerGameLog[ps.playerId]) playerGameLog[ps.playerId] = [];
        // Zapis iz hitrega pregleda (prej nalozen) nadomestimo s polnim —
        // sicer ostane brez polj, ki jih rabi Game Score v MVP kola.
        const vnos = {
          round, matchId: matchData.matchId, team: teamName,
          pts: ps.points,
          reb: (ps.offensiveRebounds || 0) + (ps.defensiveRebounds || 0),
          ast: ps.assists || 0,
          efe: ps.efficiencyCustom || ps.efficiency || 0,
          min: ps.minutes,
          fgm: (ps.twoPM || 0) + (ps.threePM || 0), fga: (ps.twoPA || 0) + (ps.threePA || 0),
          ftm: ps.fTM || 0, fta: ps.fTA || 0,
          orb: ps.offensiveRebounds || 0, drb: ps.defensiveRebounds || 0,
          stl: ps.steals || 0, blk: ps.blocksInFavor || 0, pf: ps.foulCommited || 0, tov: ps.turnovers || 0
        };
        const gl = playerGameLog[ps.playerId];
        const ix = gl.findIndex(g => g.matchId === matchData.matchId);
        if (ix < 0) gl.push(vnos); else gl[ix] = vnos;
      });
    });
  });

  // Convert to array in same format as old P
  P = Object.values(byPid).map(p => [
    p.name, p.team, p.born, p.pid, p.T, Math.round(p.MIN*10)/10,
    p.fg2m, p.fg2a, p.fg3m, p.fg3a, p.ftm, p.fta,
    p.toc, p.nap, p.obr, p.pod, p.sto, p.izs, p.izg, p.pz,
    p.blk, p.pre, p.pm, p.efe, p.pip, p.fb, p.sc
  ]);

  // Sort game logs by round
  Object.keys(playerGameLog).forEach(pid => {
    playerGameLog[pid].sort((a,b) => a.round - b.round);
  });

  _leaguePlayers = null;
  _tmAgg = {};
  // Ocene so odvisne od tekem in zapisnikov. Izračunane na hitrem pregledu bi
  // sicer ostale: ta nima zapisnikov, ELO je bil prazen in vse napovedi so
  // kazale le prednost domačega igrišča (57 % pri vsaki tekmi).
  _eloRatings = null; _bEloRatings = null;
}

function normalizeTeamName(n) {
  // Normalize to canonical full names used in LEAGUES.teams
  const map = {
    'Ilirija': 'Perspektiva Ilirija',
    'Hopsi': 'Hopsi Polzela',
    'Kansai Helios': 'Kansai Helios Domžale',
    'Calcit Volley Kamnik': 'Laško',
  };
  return map[n] || n;
}

// ═══════════════════════════════════════════════════
// WEBSOCKET - LIVE SCORES
// ═══════════════════════════════════════════════════
let ws = null;
let liveMatchId = null;

function initWebSocket() {
  // Klicano je z več mest (ob nalaganju, po podatkih, ob ponovni povezavi).
  // Brez te varovalke vsak klic odpre NOV socket čez prejšnjega: stari ostane
  // odprt, nov pa prepiše ws, zato onopen starega pošlje naročnino na novega,
  // ki je še v CONNECTING → "Failed to execute 'send'" in naročnina propade.
  if (ws && ws.readyState === WebSocket.OPEN) { subscribeToLiveMatches(); return; }
  if (ws && ws.readyState === WebSocket.CONNECTING) return;  // onopen bo poskrbel
  ws = new WebSocket('wss://zapisniki.kzs.si/cable', ['actioncable-v1-json']);
  ws.onopen = () => subscribeToLiveMatches();
  ws.onmessage = (e) => {
    const data = JSON.parse(e.data);
    if (data.type === 'ping') return;
    if (data.message && data.message.matchId) {
      const msg = data.message;
      // KZS format: {matchId, homeTeamScore, awayTeamScore, quarter, minute, started, ended}
      handleLiveScore({
        matchId: msg.matchId,
        score1:  msg.homeTeamScore,
        score2:  msg.awayTeamScore,
        quarter: msg.quarter,
        time:    msg.clock || (msg.minute ? msg.minute + "'" : ''),
        action: typeof msg.action==='string'?msg.action:'',
        ended:   msg.ended,
        started: msg.started,
      });
    }
  };
  ws.onclose = () => setTimeout(initWebSocket, 5000);
}

function subscribeToLiveMatches() {
  // Poslati se da samo po odprti povezavi; sicer to opravi onopen.
  if (!ws || ws.readyState !== WebSocket.OPEN) return;
  // Find today's matches that might be live
  const now = new Date();
  const todayMatches = [...allMatches,...Court.watchedGames(),...Portal.watched()].filter(m => {
    const d = new Date(m.dateTime);
    return Math.abs(d - now) < 4 * 3600 * 1000; // within 4h
  });
  ws.sklIds ||= new Set();
  todayMatches.forEach(m => {
    if(ws.sklIds.has(m.id))return;
    ws.sklIds.add(m.id);
    ws.send(JSON.stringify({
      command: 'subscribe',
      identifier: JSON.stringify({ channel: 'ScoreChannel', matchId: m.id })
    }));
  });
}

// handleLiveScore moved to LIVE ENGINE section above

// ═══════════════════════════════════════════════════
// INIT UI
// ═══════════════════════════════════════════════════
function initUI() {
  SKL.badge();
  Court.init();
  // Filter metov je na računalniku vedno odprt (naslov je skrit), na telefonu zaprt.
  if(matchMedia('(min-width:641px)').matches)document.getElementById('filtri-meti')?.setAttribute('open','');
  buildTeamLogoMap();
  buildPlayerPhotoMap();
  // Ekipe izpeljemo iz DEJANSKIH tekem (in igralcev), ne iz trdo kodiranega
  // seznama — tako so pravilne tudi po prestopih/izpadu v novi sezoni.
  // Iz allMatches zajamemo tudi ekipe, ki nimajo rednega dela (npr. Cedevita).
  const fromData = new Set();
  (allMatches || []).forEach(m => {
    if (m.firstTeamName)  fromData.add(normalizeTeamName(m.firstTeamName));
    if (m.secondTeamName) fromData.add(normalizeTeamName(m.secondTeamName));
  });
  P.forEach(p => { if (p[F.team]) fromData.add(normalizeTeamName(p[F.team])); });
  const lgTeams = getLg().teams;   // rezerva, če podatkov (še) ni
  const teams = fromData.size
    ? [...fromData].sort()
    : [...(lgTeams || [])].sort();

  // Team select
  const ts = document.getElementById('team-sel');
  ts.innerHTML = '';
  teams.forEach(t => { const o = document.createElement('option'); o.value = o.textContent = t; ts.appendChild(o); });

  // Team filters — only current league teams
  ['srch-team','team-filter-m'].forEach(id => {
    const el = document.getElementById(id);
    if (!el) return;
    el.innerHTML = id === 'srch-team' ? '<option value="">Vse ekipe</option>' : '<option value="">Vse ekipe</option>';
    teams.forEach(t => { const o = document.createElement('option'); o.value = o.textContent = t; el.appendChild(o); });
  });

  // Round filter — reset first, then add current league options
  const rf = document.getElementById('round-filter');
  if(rf) rf.innerHTML = '<option value="0">Vsi krogli / faze</option>';
  if(!rf) { /* paginated match view active */ }

  // Group matches by phase for proper labeling
  const phaseMap = {};
  allMatches.forEach(m => {
    const comp = m.competitions?.[0];
    const phaseId = comp?.competitionPhaseId;
    const phaseName = comp?.competitionPhaseName || 'Redni del';
    if (!phaseMap[phaseId]) phaseMap[phaseId] = {name: phaseName, rounds: new Set()};
    phaseMap[phaseId].rounds.add(m.round);
  });

  const phases = Object.values(phaseMap);
  const isMultiPhase = phases.length > 1;

  if (isMultiPhase) {
    // Show phases as groups
    phases.forEach(ph => {
      const rounds = [...ph.rounds].sort((a,b)=>a-b);
      if (ph.name === 'Redni del') {
        // Redni del — show individual rounds
        rounds.forEach(r => {
          const o = document.createElement('option');
          o.value = 'r_' + r; o.textContent = 'Krog ' + r;
          if(rf) rf.appendChild(o);
        });
      } else {
        // Playoffs — show by phase name
        const o = document.createElement('option');
        o.value = 'ph_' + ph.name; o.textContent = ph.name;
        if(rf) rf.appendChild(o);
      }
    });
  } else {
    // Single phase — just rounds.
    // rf je lahko null (postavitev brez 'round-filter'); ostale veje to že
    // upoštevajo, ta pa je manjkala — sprožilo se je šele ob sezoni z eno
    // samo fazo (nova sezona pred začetkom končnice).
    const rounds = [...new Set(allMatches.map(m => m.round))].sort((a,b)=>a-b);
    rounds.forEach(r => {
      const o = document.createElement('option');
      o.value = 'r_' + r; o.textContent = 'Krog ' + r;
      if(rf) rf.appendChild(o);
    });
  }

  // Vsebino drugih zavihkov že izriše _showTab ob obisku.
  if(document.body.dataset.view==='ekipe')renderTeam();
  if(document.body.dataset.view==='tekme')renderMatches();
  buildTicker();
  // Ob PRVEM vstopu odpri Pregled (dashboard) namesto Ekipe
  if(!window._firstTabShown){
    window._firstTabShown=true;
    try{showTabDirect('pregled');}catch(e){}
  } else if(document.getElementById('tab-pregled')?.classList.contains('active')){
    // polni podatki so tu → osveži Pregled, da se dopolnijo kartice (MVP slika ipd.)
    try{renderPregled();}catch(e){console.error(e)}
  }

  // Izbira ekip za Medsebojno. Prej so se možnosti ob vsakem klicu le dodajale:
  // prvi klic (še brez podatkov) je vpisal rezervni seznam (lanske ekipe —
  // Podčetrtek v 1. SKL), drugi pa letošnje zraven, enako ob menjavi lige.
  // Zdaj seznam vsakič na novo; izbrana ekipa ostane, če je še v ligi.
  ['h2h-team1','h2h-team2'].forEach((id,i)=>{
    const el=document.getElementById(id);
    if(!el)return;
    const prej=el.value;
    el.innerHTML=`<option value="">Ekipa ${i+1}</option>`;
    teams.forEach(t=>{const o=document.createElement('option');o.value=o.textContent=t;el.appendChild(o);});
    if(teams.includes(prej))el.value=prej;
  });
  try{renderH2H();}catch(e){}

  // Signal za usmerjevalnik. Brez njega je _routeWaitData() koncal ze pri
  // podatkih hitrega pregleda in izrisal npr. prazno lestvico, ki se nato ni
  // nikoli osvezila.
  window._fullDataLoaded = true;
}

// ═══════════════════════════════════════════════════
// HELPERS
// ═══════════════════════════════════════════════════
// ── Cas tekme ─────────────────────────────────────────────────────────────
// KZS ob objavi koledarja ure pogosto nima nastavljene in zapise 00:00Z.
// Lokalno se to izrise kot "02:00" (poleti) oziroma "01:00" (pozimi) — torej
// izmisljena nocna ura. Izmerjeno 9.10.2026: 86 od 180 tekem 3. SKL in 31 od
// 132 tekem 2. SKL. Varovalka je prej obstajala samo v Pregledu, drugod pa ne.
function brezUre(dt){ return /T00:00(:00)?(\.000)?Z?$/.test(dt||''); }
// Vrne uro ali prazno, kadar je ni. Nikoli ne vrne izmisljene.
function uraTekme(dt){
  if(!dt || brezUre(dt)) return '';
  return new Date(dt).toLocaleTimeString('sl',{hour:'2-digit',minute:'2-digit'});
}
// Datum (+ ura, ce obstaja).
function datumTekme(dt, opt){
  const o = Object.assign({day:'numeric',month:'short'}, opt||{});
  if(!brezUre(dt)) { o.hour='2-digit'; o.minute='2-digit'; }
  return new Date(dt).toLocaleDateString('sl-SI', o);
}

function pct(m,a){return a>0?Math.round(m/a*1000)/10:null}
function fmt(v,dec=1){return v===null||v===undefined?'—':(dec===0?Math.round(v):v.toFixed(dec))}
function pctCls(v){if(v===null)return '';if(v>=55)return 'phi';if(v>=40)return 'pmd';return 'plo'}
// Starost v sezoni = zacetno leto sezone minus letnik (KZS da samo letnik).
// Prej je bilo leto trdo zapisano (2025), zato so bili v sezoni 2026/27 vsi
// igralci leto premladi. Sezona 26 = 2025/26, torej zacetno leto = id + 1999;
// arhivska sezona tako dobi starost, ki so jo igralci imeli takrat.
function age(born){const sez=(typeof _currentSeason==='number'?_currentSeason:SEASON_ID);return (sez+1999)-born;}
function ageGroup(born){const a=age(born);if(a<=18)return 'U18';if(a<=21)return '19–21';if(a<=25)return '22–25';if(a<=30)return '26–30';if(a<=35)return '31–35';return '35+';}
const AGE_GROUPS=['U18','19–21','22–25','26–30','31–35','35+'];
const AGE_COLORS=['#818cf8','#60a5fa','#34d399','#facc15','#f97316','#f87171'];

function getTmAgg(team){
  if(_tmAgg[team])return _tmAgg[team];
  const tm=P.filter(p=>p[F.team]===team);
  const maxT=Math.max(...tm.map(p=>p[F.T]),1);
  _tmAgg[team]={T:maxT,fga:tm.reduce((s,p)=>s+p[F.fg2a]+p[F.fg3a],0),fta:tm.reduce((s,p)=>s+p[F.fta],0),ftm:tm.reduce((s,p)=>s+p[F.ftm],0),fgm:tm.reduce((s,p)=>s+p[F.fg2m]+p[F.fg3m],0),izg:tm.reduce((s,p)=>s+p[F.izg],0),ast:tm.reduce((s,p)=>s+p[F.pod],0),toc:tm.reduce((s,p)=>s+p[F.toc],0)};
  return _tmAgg[team];
}

function getLeaguePlayers(){
  if(_leaguePlayers)return _leaguePlayers;
  const groups={};
  P.forEach(p=>{const key=p[F.name]+'_'+p[F.born];if(!groups[key])groups[key]=[];groups[key].push(p);});
  _leaguePlayers=Object.values(groups).map(grp=>{
    if(grp.length===1)return grp[0];
    const merged=[...grp[0]];
    merged[F.team]=grp.map(p=>p[F.team]).join(' / ');
    [F.T,F.MIN,F.fg2m,F.fg2a,F.fg3m,F.fg3a,F.ftm,F.fta,F.toc,F.nap,F.obr,F.pod,F.sto,F.izs,F.izg,F.pz,F.blk,F.pre,F.pm,F.efe,F.pip,F.fb,F.sc].forEach(fi=>{merged[fi]=grp.reduce((s,p)=>s+p[fi],0);});
    return merged;
  });
  return _leaguePlayers;
}

// ═══ PER — Player Efficiency Rating (John Hollinger) ═══
// Prej je bila tu lastna linearna formula z oznako PER: brez minut, brez tempa,
// brez normalizacije — povprecje je bilo ~11, ne 15, kot je pisalo ob lestvici.
// Zdaj je prava formula (kot na Basketball-Reference):
//   uPER  = na minuto; vsaka akcija utezena z vrednostjo posesti v ligi (VOP),
//           podaje in koši glede na delez asistiranih metov ekipe,
//           skoki glede na delez obrambnih skokov v ligi (DRB%)
//   aPER  = uPER x (tempo lige / tempo ekipe) — hitre ekipe ne napihnejo stevilk
//   PER   = aPER x 15 / povprecje lige (utezeno z minutami) -> liga ima vedno 15
// Tempo: posesti na 40 minut iz lastnih posesti ekipe (FGA - OR + TO + 0,44 FTA);
// nasprotnikovih v zbirniku igralcev nimamo, razlika je zanemarljiva.
// 3. SKL nima minut ne poskusov — tam PER ni mogoc (null).
var _perCache=null;
function _perLiga(){
  const LP=getLeaguePlayers();
  if(_perCache&&_perCache.LP===LP&&_perCache.P===P)return _perCache;
  const c={LP,P,ok:false,vrstica:new WeakMap(),igralec:new Map()};
  _perCache=c;
  const sum=f=>P.reduce((s,p)=>s+(f(p)||0),0);
  const lg={FG:sum(p=>p[F.fg2m]+p[F.fg3m]),FGA:sum(p=>p[F.fg2a]+p[F.fg3a]),FT:sum(p=>p[F.ftm]),FTA:sum(p=>p[F.fta]),
    AST:sum(p=>p[F.pod]),ORB:sum(p=>p[F.nap]),TRB:sum(p=>p[F.nap]+p[F.obr]),TOV:sum(p=>p[F.izg]),PF:sum(p=>p[F.pz]),
    PTS:sum(p=>p[F.toc]),MIN:sum(p=>p[F.MIN])};
  if(!(lg.MIN>0&&lg.FGA>0&&lg.FG>0&&lg.FT>0&&lg.PF>0&&lg.TRB>0))return c;
  const poss=x=>x.FGA-x.ORB+x.TOV+0.44*x.FTA;
  const VOP=lg.PTS/poss(lg);
  const DRBp=(lg.TRB-lg.ORB)/lg.TRB;
  const factor=(2/3)-(0.5*(lg.AST/lg.FG))/(2*(lg.FG/lg.FT));
  const lgPace=poss(lg)/(lg.MIN/5)*40;
  const ek={};
  P.forEach(p=>{const e=ek[p[F.team]]||(ek[p[F.team]]={FG:0,FGA:0,AST:0,ORB:0,TOV:0,FTA:0,MIN:0});
    e.FG+=p[F.fg2m]+p[F.fg3m];e.FGA+=p[F.fg2a]+p[F.fg3a];e.AST+=p[F.pod];e.ORB+=p[F.nap];e.TOV+=p[F.izg];e.FTA+=p[F.fta];e.MIN+=p[F.MIN];});
  Object.values(ek).forEach(e=>{e.pace=e.MIN>0&&poss(e)>0?poss(e)/(e.MIN/5)*40:lgPace;e.af=e.FG>0?e.AST/e.FG:lg.AST/lg.FG;});
  let wsum=0,msum=0;
  const aper=new Map();
  P.forEach(p=>{
    const MP=p[F.MIN]; if(!(MP>0))return;
    const tm=ek[p[F.team]];
    const FG=p[F.fg2m]+p[F.fg3m],FGA=p[F.fg2a]+p[F.fg3a],FT=p[F.ftm],FTA=p[F.fta];
    const ORB=p[F.nap],TRB=p[F.nap]+p[F.obr];
    const u=(1/MP)*(
        p[F.fg3m]
      + (2/3)*p[F.pod]
      + (2-factor*tm.af)*FG
      + FT*0.5*(1+(1-tm.af)+(2/3)*tm.af)
      - VOP*p[F.izg]
      - VOP*DRBp*(FGA-FG)
      - VOP*0.44*(0.44+0.56*DRBp)*(FTA-FT)
      + VOP*(1-DRBp)*(TRB-ORB)
      + VOP*DRBp*ORB
      + VOP*p[F.sto]
      + VOP*DRBp*p[F.blk]
      - p[F.pz]*((lg.FT/lg.PF)-0.44*(lg.FTA/lg.PF)*VOP));
    const a=u*(lgPace/tm.pace);
    aper.set(p,a); wsum+=a*MP; msum+=MP;
  });
  if(!(msum>0)||!(wsum>0))return c;
  const k=15/(wsum/msum);
  const zbir={};
  aper.forEach((a,p)=>{
    c.vrstica.set(p,a*k);
    const key=p[F.name]+'_'+p[F.born], z=zbir[key]||(zbir[key]={w:0,m:0});
    z.w+=a*k*p[F.MIN]; z.m+=p[F.MIN];
  });
  Object.entries(zbir).forEach(([key,z])=>c.igralec.set(key,z.w/z.m));
  c.ok=true;
  return c;
}
// Prag: PER iz nekaj minut je sum (en zadet met v dveh minutah = PER 40).
// Najmanj 10 min/tekmo in tekme po pragu, ki sledi sezoni.
function perOf(p){
  if(!p||!(p[F.T]>=pragTekem(5))||!(p[F.MIN]/p[F.T]>=10))return null;
  const c=_perLiga(); if(!c.ok)return null;
  const v=c.vrstica.has(p)?c.vrstica.get(p):c.igralec.get(p[F.name]+'_'+p[F.born]);
  return (v===undefined||!isFinite(v))?null:Math.round(v*10)/10;
}
// Brez poskusov iz igre (3. SKL) bi delili samo s prostimi meti -> TS 250 %.
function tsOf(p){if(!leagueHasFullStats())return null;const fga=p[F.fg2a]+p[F.fg3a],denom=2*(fga+0.44*p[F.fta]);return denom>0&&fga+p[F.fta]>=10?Math.round(p[F.toc]/denom*1000)/10:null;}
// Ali ima trenutna liga POLNO statistiko? (3. SKL nima minut/EFE/skokov/poskusov)
// Cache se počisti ob menjavi lige skupaj z ostalimi.
let _leagueFullStats=null;
function leagueHasFullStats(){
  if(_leagueFullStats!==null)return _leagueFullStats;
  if(!P.length)return true;
  // Polna stat = obstajajo minute IN poskusi metov (3. liga nima nobenega)
  const totMin=P.reduce((s,p)=>s+(p[F.MIN]||0),0);
  const totFga=P.reduce((s,p)=>s+(p[F.fg2a]||0)+(p[F.fg3a]||0),0);
  _leagueFullStats=(totMin>0&&totFga>0);
  return _leagueFullStats;
}
function usgOf(p){if(p[F.MIN]<10)return null;const tm=getTmAgg(p[F.team]),tmMP=tm.T*5*40,fga=p[F.fg2a]+p[F.fg3a];return Math.round(((fga+0.44*p[F.fta]+p[F.izg])*tmMP/5)/(p[F.MIN]*(tm.fga+0.44*tm.fta+tm.izg))*1000)/10;}

// ═══════════════════════════════════════════════════
// COLUMNS
// ═══════════════════════════════════════════════════
const COLS=[
  {k:'name',lbl:'IGRALEC',fmt:(p,m)=>p[F.name],tip:''},
  {k:'T',lbl:'T',fmt:(p,m)=>p[F.T],tip:'Tekme'},
  {k:'MIN',lbl:'MIN',fmt:(p,m)=>m==='avg'?fmt(p[F.MIN]/p[F.T]):fmt(p[F.MIN],0),tip:'Minute'},
  {k:'fg2',lbl:'2T%',fmt:(p,m)=>{const v=pct(p[F.fg2m],p[F.fg2a]);const sub=m==='avg'?`${fmt(p[F.fg2m]/p[F.T],1)}/${fmt(p[F.fg2a]/p[F.T],1)}`:`${p[F.fg2m]}/${p[F.fg2a]}`;return `<div class="td-pct"><span class="${pctCls(v)}">${fmt(v)}%</span><span class="td-pct-sub">${p[F.fg2a]>0?sub:'—'}</span></div>`},tip:'2T% — Odstotek zadetih metov za 2 točki\nZadeti 2T / Vsi 2T meti × 100\n55%+ odlično, 40-55% povprečje'},
  {k:'fg3',lbl:'3T%',fmt:(p,m)=>{const v=pct(p[F.fg3m],p[F.fg3a]);const sub=m==='avg'?`${fmt(p[F.fg3m]/p[F.T],1)}/${fmt(p[F.fg3a]/p[F.T],1)}`:`${p[F.fg3m]}/${p[F.fg3a]}`;return `<div class="td-pct"><span class="${pctCls(v)}">${fmt(v)}%</span><span class="td-pct-sub">${p[F.fg3a]>0?sub:'—'}</span></div>`},tip:'3T% — Odstotek zadetih metov za 3 točke\nZadeti 3T / Vsi 3T meti × 100\n35%+ odlično, 25-35% povprečje'},
  {k:'met',lbl:'MET%',fmt:(p,m)=>{const tm=p[F.fg2m]+p[F.fg3m],ta=p[F.fg2a]+p[F.fg3a];const v=pct(tm,ta);const sub=m==='avg'?`${fmt(tm/p[F.T],1)}/${fmt(ta/p[F.T],1)}`:`${tm}/${ta}`;return `<div class="td-pct"><span class="${pctCls(v)}">${fmt(v)}%</span><span class="td-pct-sub">${ta>0?sub:'—'}</span></div>`},tip:'MET% — Skupni odstotek zadetih metov\n(Zadeti 2T + Zadeti 3T) / (Vsi 2T + Vsi 3T) × 100\nNe vključuje prostih metov.'},
  {k:'pm',lbl:'PM%',fmt:(p,m)=>{const v=pct(p[F.ftm],p[F.fta]);const sub=m==='avg'?`${fmt(p[F.ftm]/p[F.T],1)}/${fmt(p[F.fta]/p[F.T],1)}`:`${p[F.ftm]}/${p[F.fta]}`;return `<div class="td-pct"><span class="${pctCls(v)}">${fmt(v)}%</span><span class="td-pct-sub">${p[F.fta]>0?sub:'—'}</span></div>`},tip:'PM% — Odstotek zadetih prostih metov\nZadeti PM / Vsi PM × 100\n75%+ odlično, pod 60% slabo'},
  {k:'toc',lbl:'TOČ',fmt:(p,m)=>m==='avg'?fmt(p[F.toc]/p[F.T]):p[F.toc],tip:'TOČ — Točke\nSkupno ali povprečje na tekmo (per game).'},
  {k:'nap',lbl:'NAP',fmt:(p,m)=>m==='avg'?fmt(p[F.nap]/p[F.T]):p[F.nap],tip:'Napadalni skoki'},
  {k:'obr',lbl:'OBR',fmt:(p,m)=>m==='avg'?fmt(p[F.obr]/p[F.T]):p[F.obr],tip:'Obrambni skoki'},
  {k:'sk',lbl:'SK',fmt:(p,m)=>{const v=p[F.nap]+p[F.obr];return m==='avg'?fmt(v/p[F.T]):v},tip:'SK — Skupni skoki\nNapadalni (NAP) + Obrambni (OBR) skoki.'},
  {k:'pod',lbl:'POD',fmt:(p,m)=>m==='avg'?fmt(p[F.pod]/p[F.T]):p[F.pod],tip:'POD — Podaje (asistence)\nPodaje ki neposredno vodijo do koša.'},
  {k:'sto',lbl:'STO',fmt:(p,m)=>m==='avg'?fmt(p[F.sto]/p[F.T]):p[F.sto],tip:'STO — Ukradene žoge'},
  {k:'izg',lbl:'IZG',fmt:(p,m)=>m==='avg'?fmt(p[F.izg]/p[F.T]):p[F.izg],tip:'IZG — Izgube žoge\nKoliko krat je nasprotnik prevzel žogo.'},
  {k:'pz',lbl:'PŽ',fmt:(p,m)=>m==='avg'?fmt(p[F.pz]/p[F.T]):p[F.pz],tip:'Osebne napake'},
  {k:'blk',lbl:'BLK',fmt:(p,m)=>m==='avg'?fmt(p[F.blk]/p[F.T]):p[F.blk],tip:'BLK — Blokade\nBLK = blokirani meti nasprotnikov (dal)\nPRE = lastni meti ki so bili blokirani (prejel)'},
  {k:'pm_p',lbl:'+/−',fmt:(p,m)=>m==='avg'?fmt(p[F.pm]/p[F.T]):(p[F.pm]>0?'+':'')+p[F.pm],tip:'+/− — Plus/Minus\nRazlika v rezultatu ko je ta igralec na igrišču.\nPozitivno = ekipa vodi ko igra, negativno = zaostaja.'},
  {k:'efe',lbl:'EFE',fmt:(p,m)=>m==='avg'?fmt(p[F.efe]/p[F.T]):p[F.efe],tip:'EFE — Efektivnost (KZS formula)\nTOČ + SK + POD + STO + BLK - zgrešeni meti - IZG - napake\nUradno merilo KZS. Povprečje ≈ 10-15/tekmo.'},
  {k:'ts',lbl:'TS%',fmt:(p,m)=>{const fga=p[F.fg2a]+p[F.fg3a],denom=2*(fga+0.44*p[F.fta]);if(!leagueHasFullStats()||denom<4||fga+p[F.fta]<20)return '<span style="color:var(--mut);font-size:.7rem">min</span>';const v=Math.round(p[F.toc]/denom*1000)/10;const cls=v>=60?'phi':v>=50?'pmd':'plo';return `<div class="td-pct"><span class="${cls}">${v.toFixed(1)}%</span><span class="td-pct-sub">${fga+p[F.fta]} psk</span></div>`},tip:'TS% — True Shooting %\nNajboljši pokazatelj strelske učinkovitosti.\nUpošteva 2T, 3T in proste mete skupaj.\nFormula: Točke / (2 × (FGA + 0.44 × FTA))\nPovprečje lige ≈ 55%, odlično ≥ 60%'},
  {k:'at',lbl:'A/T',fmt:(p,m)=>{if(p[F.izg]===0)return p[F.pod]>0?'∞':'—';return fmt(p[F.pod]/p[F.izg],2)},tip:'A/T — Assist/Turnover razmerje\nPOD / IZG — koliko asistenc na vsako izgubo.\n2.0+ = dober razdeljevalec\nPod 1.0 = preveč izgub'},
  {k:'usg',lbl:'USG%',fmt:(p,m)=>{if(p[F.MIN]<10)return '<span style="color:var(--mut);font-size:.7rem">min</span>';const tm=getTmAgg(p[F.team]),tmMP=tm.T*5*40,fga=p[F.fg2a]+p[F.fg3a];const v=((fga+0.44*p[F.fta]+p[F.izg])*tmMP/5)/(p[F.MIN]*(tm.fga+0.44*tm.fta+tm.izg));const pv=Math.round(v*1000)/10;const cls=pv>=30?'phi':pv>=20?'pmd':'plo';return '<div class="td-pct"><span class="'+cls+'">'+pv.toFixed(1)+'%</span></div>'},tip:'USG% — Usage Rate\n% ekipnih napadov ki gre skozi tega igralca\n(met, prosti met ali izguba žoge).\n30%+ = zvezda ekipe\n15-20% = role player'},
  {k:'per',lbl:'PER',fmt:(p,m)=>{const v=perOf(p);if(v===null)return '<span style="color:var(--mut);font-size:.7rem">min</span>';const cls=v>=20?'phi':v>=12?'pmd':'plo';return '<div class="td-pct"><span class="'+cls+'">'+v.toFixed(1)+'</span></div>'},tip:'PER — Player Efficiency Rating (Hollinger)\nVrednost igralca na minuto, prilagojena tempu ekipe.\nPovprečje lige je vedno 15, odlično ≥ 20, zvezdniško ≥ 25.\nPrikazan od 10 min na tekmo naprej.'},
  {k:'pip',lbl:'PiP',fmt:(p,m)=>m==='avg'?fmt(p[F.pip]/p[F.T]):p[F.pip],tip:'PiP — Points in the Paint\nTočke dosežene z metom iz raketinega območja.\nPokaže dominanco pod košem.'},
  {k:'fb',lbl:'FB',fmt:(p,m)=>m==='avg'?fmt(p[F.fb]/p[F.T]):p[F.fb],tip:'FB — Fast Break Points\nTočke dosežene v protinapadih.\nPokaže atletičnost in hitrost prehoda.'},
];

const GRPS=[
  {lbl:'',cls:'gr-em',span:3},{lbl:'MET',cls:'gr-met',span:4},{lbl:'SKOKI',cls:'gr-sk',span:3},
  {lbl:'',cls:'gr-em',span:1},{lbl:'OS. NAPAKE',cls:'gr-on',span:3},{lbl:'',cls:'gr-em',span:1},
  {lbl:'EFE',cls:'gr-em',span:1},{lbl:'NAPREDNO',cls:'gr-met',span:3},{lbl:'BONUS',cls:'gr-bl',span:2},
];

function sortVal(p,k){
  if(k==='name')return p[F.name];if(k==='T')return p[F.T];if(k==='MIN')return p[F.MIN];
  if(k==='fg2')return pct(p[F.fg2m],p[F.fg2a])??-1;if(k==='fg3')return pct(p[F.fg3m],p[F.fg3a])??-1;
  if(k==='met')return pct(p[F.fg2m]+p[F.fg3m],p[F.fg2a]+p[F.fg3a])??-1;
  if(k==='pm')return pct(p[F.ftm],p[F.fta])??-1;
  if(k==='ts'){const fga=p[F.fg2a]+p[F.fg3a],d=2*(fga+0.44*p[F.fta]);return(leagueHasFullStats()&&d>0&&fga+p[F.fta]>=20)?p[F.toc]/d*100:-1;}
  if(k==='at')return p[F.izg]>0?p[F.pod]/p[F.izg]:-1;
  if(k==='usg'){if(p[F.MIN]<10)return-1;const tm=getTmAgg(p[F.team]),tmMP=tm.T*5*40,fga=p[F.fg2a]+p[F.fg3a];return((fga+0.44*p[F.fta]+p[F.izg])*tmMP/5)/(p[F.MIN]*(tm.fga+0.44*tm.fta+tm.izg));}
  if(k==='per'){const v=perOf(p);return v===null?-999:v;}
  if(k==='pm_p')return p[F.pm];
  // Stats that respect mode (avg vs tot)
  const t = Math.max(p[F.T],1);
  const div = mode==='avg' ? t : 1;
  if(k==='toc')return p[F.toc]/div;
  if(k==='nap')return p[F.nap]/div;
  if(k==='obr')return p[F.obr]/div;
  if(k==='sk')return (p[F.nap]+p[F.obr])/div;
  if(k==='pod')return p[F.pod]/div;
  if(k==='sto')return p[F.sto]/div;
  if(k==='izg')return p[F.izg]/div;
  if(k==='pz')return p[F.pz]/div;
  if(k==='blk')return p[F.blk]/div;
  if(k==='efe')return p[F.efe]/div;
  if(k==='pip')return p[F.pip]/div;
  if(k==='fb')return p[F.fb]/div;
  return 0;
}

// ═══════════════════════════════════════════════════
// RENDER TEAM
// ═══════════════════════════════════════════════════
// ── Merjenje uporabe ──────────────────────────────────────────────────────
// GoatCounter sam prešteje en ogled ob nalaganju strani. Ker je to ena sama
// stran brez naslovov za posamezne zavihke, bi bil to tudi edini podatek, ki
// bi ga kdaj dobili — ne bi vedeli, kaj od 25 zavihkov kdo sploh odpre.
// Zato menjavo zavihka, vstop in menjavo lige javimo kot dogodek.
// Ko bo stran dobila prave naslove (#/zavihek/...), to nadomestimo z navadnim
// štetjem ogledov in ta funkcija lahko odpade.
//
// Čakalna vrsta: skripta GoatCounterja se nalaga z "async", prvi dogodki
// (vstop, vstopni zaslon) pa nastanejo takoj ob kliku. Brez vrste bi tiho
// odpadli — in to sistematično, ne naključno: podšteti bi bili ravno
// najpogostejši dogodki, kar je slabše kot nobena meritev.
let _gcQueue = [];
function _gcFlush(){
  if(!(window.goatcounter && typeof window.goatcounter.count==='function')) return false;
  while(_gcQueue.length){
    try{ window.goatcounter.count(_gcQueue.shift()); }catch(e){}
  }
  return true;
}
function gcEvent(path, title){
  _gcQueue.push({path:path, title:title||path, event:true});
  if(_gcQueue.length>50) _gcQueue.shift();   // varovalka, če skripta ne pride
  _gcFlush();
}
// Če se skripta naloži šele po prvih dogodkih, vrsto izpraznimo takrat.
window.addEventListener('load', ()=>{
  let n=0;
  const t=setInterval(()=>{ if(_gcFlush() || ++n>20) clearInterval(t); }, 500);
});

// ═══════════════════════════════════════════════════
// NASLOVI — da se da povezavo do vsebine deliti
// ═══════════════════════════════════════════════════
// GitHub Pages ne zna prepisovati poti, zato uporabljamo lojtro. Oblike:
//
//   #/liga1/pregled             zavihek
//   #/liga1/igralec/12345       profil igralca
//   #/liga1/ekipa/Krka          profil ekipe
//   #/liga1/tekma/2888432       zapisnik tekme
//   ...?s=26                    arhivska sezona (aktualne ne pripenjamo)
//
// Igralca naslavljamo s pid in NE z indeksom v P: indeks je odvisen od
// vrstnega reda nalaganja, zato bi ista povezava jutri odprla drugega igralca.
//
// POZOR pri pričakovanjih: Google del naslova za lojtro odreže, zato to NI
// izboljšava za iskalnike — za to bi bile potrebne resnične poti in vnaprej
// izrisane strani. Tu gre za deljive povezave, gumb nazaj in preživetje
// osvežitve strani.
let _routeLast = '';        // zadnji naslov, ki smo ga zapisali sami
let _routeRestoring = false; // med obnavljanjem stanja ne pišemo nazaj

function _routeWrite(parts, push){
  if(_routeRestoring) return;
  const clean = parts.filter(x=>x!==undefined && x!==null && x!=='');
  if(!clean.length) return;
  let h = '#/' + clean.map(x=>encodeURIComponent(String(x))).join('/');
  if(typeof _currentSeason!=='undefined' && _currentSeason !== SEASON_ID) h += '?s=' + _currentSeason;
  if(h === location.hash) return;
  _routeLast = h;
  try{
    // Zavihki gredo v zgodovino (gumb nazaj se vrne na prejšnjega), modali pa
    // naslov le zamenjajo — sicer bi zapiranje modala pustilo prazen vnos.
    if(push) history.pushState(null,'',h); else history.replaceState(null,'',h);
  }catch(e){}
}

function _routeParse(h){
  h = String(h||'').replace(/^#\/?/, '');
  if(!h) return null;
  let season = null;
  const q = h.indexOf('?');
  if(q >= 0){
    const s = parseInt(new URLSearchParams(h.slice(q+1)).get('s'), 10);
    if(!isNaN(s)) season = s;
    h = h.slice(0, q);
  }
  let seg;
  try{ seg = h.split('/').filter(Boolean).map(decodeURIComponent); }
  catch(e){ return null; }   // pokvarjen naslov — raje normalen vstop
  if(!seg.length) return null;
  return {liga:seg[0], kind:seg[1]||'pregled', arg:seg[2]||null, season:season};
}

// Naslov trenutnega stanja — uporabimo ga po zapiranju modala.
function _routeTab(){
  const el = document.querySelector('.tab.active');
  return el ? el.id.replace(/^tab-/,'') : 'pregled';
}

// Podatki se nalagajo asinhrono in po več poteh (hitri pregled, polni fetch,
// menjava sezone), zato namesto vpletanja v vse te poti počakamo na rezultat.
// Čakamo na _fullDataLoaded in ne na allMatches: hitri pregled napolni
// allMatches že po nekaj desetinkah, a lestvica in statistike iz njega še ne
// nastanejo — povezava do lestvice je zato odprla prazno tabelo.
async function _routeWaitData(ms){
  const t0 = Date.now();
  while(Date.now() - t0 < (ms||25000)){
    if(window._fullDataLoaded) return true;
    await new Promise(r=>setTimeout(r,120));
  }
  return false;   // po izteku vseeno izrišemo, kar imamo
}

// 3x3 je skrit (lanski podatki, se ne posodablja). Stare povezave #/3x3 gredo
// na obicajen vstop namesto na zastarelo stran.
var TRI_X_TRI = false;   // var: routeBoot se lahko poklice pred to vrstico
async function _routeApply(r){
  if(r && r.liga==='3x3' && !TRI_X_TRI) return;
  if(!r) return;
  _routeRestoring = true;
  try{
    // Sezono moramo obravnavati tudi tu, ne le ob vstopu: menjava lojtre na
    // že naloženi strani (gumb nazaj, prilepljena povezava) strani ne naloži
    // znova, zato routeBoot() takrat sploh ne teče.
    const wantSeason = r.season || SEASON_ID;
    const keep=Tehnicne.keepForDetail(r.kind)&&(wantSeason!==_currentSeason||r.liga!==currentLeague);
    if(wantSeason !== _currentSeason && typeof switchSeason==='function'){
      await switchSeason(wantSeason);
      const sel=document.getElementById('season-select');
      if(sel) sel.value=String(wantSeason);
    }
    // Dokler stoji vstopni zaslon, nobena liga se ni nalozena — currentLeague
    // je takrat se privzeti 'liga1'. Primerjava z njim bi zato pri povezavi na
    // 1. SKL preskocila nalaganje in pustila prazno stran, vstopni zaslon
    // (z-index 3000) pa bi ostal cez vse. Sem pridemo brez routeBoot() vedno,
    // kadar se naslov zamenja na ze odprti strani: prilepljena povezava, gumb
    // nazaj. Takrat gremo skozi isti vstop kot ob kliku na ligo.
    const hero = document.getElementById('hero-overlay');
    const naVstopu = hero && getComputedStyle(hero).display !== 'none';
    if(r.liga && (LEAGUES[r.liga] || r.liga==='3x3')){
      if(naVstopu && r.liga !== '3x3' && typeof selectLeague==='function'){
        selectLeague(r.liga);              // nalozi ligo in skrije vstopni zaslon
      } else if(r.liga !== currentLeague){
        await switchLeague(r.liga);
      }
      if(hero) hero.style.display='none';  // 3x3 nima selectLeague()
    }
    if(r.liga === '3x3') return;
    if(keep)Tehnicne.resume();
    await _routeWaitData();
    if(r.kind === 'igralec'){
      const pid = parseInt(r.arg,10);
      const idx = (typeof P!=='undefined' && P) ? P.findIndex(x=>x[F.pid]===pid) : -1;
      if(idx >= 0) showPlayer(idx);
      else toast('Igralca iz povezave ni v tej sezoni','🔍');
    } else if(r.kind === 'ekipa' && r.arg){
      showTeamProfile(r.arg);
    } else if(r.kind === 'tekma' && r.arg){
      await openMatch(parseInt(r.arg,10));
    } else if(r.kind==='tehnicne'){
      Tehnicne.route(r.arg);
    } else if(r.kind==='skavt'&&r.arg){
      Portal.scout(r.arg);
    } else if(r.kind==='dan'&&r.arg&&/^\d{4}-\d{2}-\d{2}$/.test(r.arg)&&Number.isFinite(Date.parse(r.arg))){
      Portal.date(r.arg);
    } else if(document.getElementById('tab-'+r.kind)){
      showTab(r.kind);
    }
  }catch(e){ console.warn('routeApply:', e); }
  finally{
    _routeRestoring = false;
    _routeLast = location.hash;
  }
}

// Vstop neposredno po povezavi: preskoči vstopno stran in naloži pravo ligo.
// Vrne true, če je naslov prevzel vstop.
function routeBoot(){
  const r = _routeParse(location.hash);
  if(!r) return false;
  const lg = (LEAGUES[r.liga] || (r.liga==='3x3' && TRI_X_TRI)) ? r.liga : null;
  if(!lg) return false;
  _routeLast = location.hash;
  (async()=>{
    try{
      if(r.season && typeof switchSeason==='function' && r.season !== _currentSeason){
        _currentSeason = r.season; _seasonSwitched = true;
      }
      if(lg === '3x3'){ document.getElementById('hero-overlay').style.display='none'; await switchLeague('3x3'); return; }
      // Zastavico postavimo ŽE tu: selectLeague() sicer zapiše naslov
      // vstopnega zaslona in s tem povozi ravno povezavo, po kateri smo prišli.
      _routeRestoring = true;
      selectLeague(lg);
      await _routeApply(Object.assign({}, r, {liga:lg}));
    }catch(e){ console.warn('routeBoot:', e); }
  })();
  return true;
}

// Gumb nazaj/naprej ali prilepljena povezava med uporabo.
window.addEventListener('hashchange', ()=>{
  if(location.hash === _routeLast) return;   // to smo zapisali sami
  const r = _routeParse(location.hash);
  if(r) _routeApply(r);
});

// Premakne drsni podcrtaj pod trenutni zavihek. Gumbi so v vrstici z
// vodoravnim drsenjem, zato racunamo offsetLeft glede na .nav-row (ta je
// position:relative), ne glede na zaslon — tako podcrtaj ostane pravilno
// postavljen tudi, ko je vrstica zdrsnjena.
function moveNavIndicator(){
  const ind=document.getElementById('nav-ind');
  const row=ind&&ind.parentElement;
  if(!ind||!row)return;
  const btn=row.querySelector('.nb.active');
  // Na telefonu je ta navigacija skrita (spodaj je svoja), takrat sirina = 0.
  if(!btn||!btn.offsetWidth){ ind.classList.remove('on'); return; }
  ind.style.width=btn.offsetWidth+'px';
  ind.style.transform='translateX('+btn.offsetLeft+'px)';
  ind.classList.add('on');
}
// Vsebina zavihka se izrise sele za showTab(). Ce se pri tem spremeni visina
// strani, se pojavi ali izgine navpicni drsnik, vrstica z gumbi (ki je
// centrirana) se premakne — merjeno natanko 5 px. Dva okvirja zamika tega ne
// ujameta zanesljivo, ker nekateri zavihki podatke dobijo pozneje, zato
// vrstico opazujemo in kazalec popravimo ob vsaki spremembi njene sirine.
function moveNavIndicatorSoon(){
  moveNavIndicator();
  requestAnimationFrame(()=>requestAnimationFrame(moveNavIndicator));
}
if(typeof ResizeObserver!=='undefined'){
  document.addEventListener('DOMContentLoaded',()=>{
    const row=document.getElementById('nav-ind')?.parentElement;
    if(row) new ResizeObserver(()=>moveNavIndicator()).observe(row);
  });
}
window.addEventListener('resize',()=>{
  try{moveNavIndicator();}catch(e){}
  // Ob prehodu cez mejo 640 px se spremeni tudi napis v izbirniku sezone.
  try{initSeasonSelector();}catch(e){}
});

// Prehod med zavihki odigramo SAMO, ko uporabnik klikne v meniju. Prehod
// izvede spremembo asinhrono (okvir kasneje); klici iz kode (povezave, gumb
// nazaj, nalaganje) pa pricakujejo, da je zavihek zamenjan takoj, ko se
// showTab() vrne — zato tam ostane sinhrono kot prej.
var _vtKlik = false;
document.addEventListener('click', e=>{
  if(e.target.closest && e.target.closest('.nb,.mbn-btn')){
    _vtKlik = true;
    setTimeout(()=>{ _vtKlik = false; }, 0);
  }
}, true);
// Smer: zavihek desno v meniju pride z desne, levo z leve — kot v aplikaciji.
function _smerZavihka(t){
  const mob = document.getElementById('mobile-nav');
  const sel = (mob && getComputedStyle(mob).display!=='none') ? '.mbn-btn, .mm-item' : '.nav .nb';
  const vrstni = [...document.querySelectorAll(sel)].map(b=>{
    const m=(b.getAttribute('onclick')||'').match(/(?:showTab|mmGo)\('([^']+)'/); return m&&m[1];
  });
  const zdaj = ((document.querySelector('.tab.active')||{}).id||'').replace('tab-','');
  const a=vrstni.indexOf(zdaj), b=vrstni.indexOf(t);
  return (a>=0 && b>=0 && b<a) ? 'nazaj' : 'naprej';
}
function showTab(t){
  const zdaj = ((document.querySelector('.tab.active')||{}).id||'').replace('tab-','');
  if(_vtKlik && t!==zdaj){
    _vtKlik = false;
    _vt('tab-'+_smerZavihka(t), ()=>_showTab(t));
    return;
  }
  _showTab(t);
}
// Naslov strani (smer A) — vstavi se na vrh zavihka, ce ga se ni. Samo za
// zavihke, ki so ze predelani; Pregled ima svojega.
// [naslov, kljuc razlage (infoTip), podnaslov — privzeto liga · sezona]
const STRAN_NASLOV={
  dan:['Tekmovalni dan',null,'Rezultati in prenosi vseh treh lig'],forma:['Forma igralcev'],simulator:['Simulator lestvice'],skavt:['Skavtsko poročilo'],utrinki:['Zanimivosti'],
  live:['V živo'], lestvica:['Lestvica'], tekme:['Tekme'], liga:['Vodilni'], ekipe:['Ekipe'],
  mvp:['MVP','mvp'], iskanje:['Iskanje'], transferji:['Prestopi'], mladi:['Mladi',null,'Slovenske mladinske lige'],
  compare:['Primerjava igralcev'], rekordi:['Rekordi'], starost:['Starost'], nerd:['Nerd statistika'],
  teamstats:['Ekipna statistika'], power:['Power Ranking','power'], belo:['bElo','belo'], h2h:['Medsebojno'],
  race:['Po krogih'], seznum:['Sezona v številkah'], napovedi:['Napovedi'], sodniki:['Sodniki'], tehnicne:['Tehnične napake'],
  obisk:['Obisk tekem'], social:['Social']
};
function _stranGlava(t){
  const el=document.getElementById('tab-'+t), d=STRAN_NASLOV[t]; if(!el||!d)return;
  let h=el.querySelector(':scope > .stran-h');
  if(!h){h=document.createElement('div');h.className='stran-h';el.prepend(h);}
  const sez=typeof _currentSeason==='number'?` · ${_currentSeason+1999}/${String(_currentSeason+2000).slice(-2)}`:'';
  const sub=d[2]||(((getLg()||{}).name||'')+sez);
  h.innerHTML=`<h1>${d[0]}${d[1]&&typeof infoTip==='function'?infoTip(d[1]):''}</h1><div class="stran-sub">${sub}</div>`;
}
function _showTab(t){
  // Faza velja samo za Vodilne ali Ekipe. Drugi pogledi potrebujejo celotno sezono.
  if(t!=='liga'&&ligaPhase!=='all')setLigaPhase('all',false);
  if(t!=='ekipe')document.getElementById('phase-filter').value='all';
  if(t!=='ekipe'&&t!=='liga'&&_playerPhase!=='all')aggregatePlayers('all');
  gcEvent('zavihek/'+t, 'Zavihek: '+t);
  try{_stranGlava(t);}catch(e){}
  // Zapri morebitne odprte modale (profil/ekipa/tekma...) ob menjavi zavihka
  _MODALS.forEach(({id,close})=>{
    const el=document.getElementById(id);
    if(el&&getComputedStyle(el).display!=='none'&&typeof window[close]==='function')window[close]();
  });
  // Stop race playback when navigating away
  if(t!=='race'&&_racePlayTimer){clearInterval(_racePlayTimer);_racePlayTimer=null;const rb=document.getElementById('race-play');if(rb){rb.textContent='▶';rb.classList.remove('playing');}}
  document.querySelectorAll('.tab').forEach(e=>e.classList.remove('active'));
  document.querySelectorAll('.nb').forEach(e=>e.classList.remove('active'));
  const tabEl=document.getElementById('tab-'+t);
  if(!tabEl){console.warn('showTab: ni elementa tab-'+t);return;}
  tabEl.classList.add('active');
  _routeWrite([currentLeague,t],true);
  if(!tabEl.querySelector('.pl-compact')&&['lestvica','liga','ekipe','teamstats','forma','utrinki','simulator','skavt','tekme','dan','tehnicne'].includes(t)){
    const c=document.createElement('button');c.className='ct-btn pl-compact';c.textContent='Strnjeno';c.onclick=()=>Portal.compact(true);
    (tabEl.querySelector('.stran-h')||tabEl).append(c);Portal.compact();
  }
  window.scrollTo({top:0,behavior:'instant'});
  // Mark active nav button safely (works both from click and programmatic call)
  document.querySelectorAll('.nb').forEach(b=>{
    if(b.getAttribute('onclick')?.includes("'"+t+"'")) b.classList.add('active');
  });
  moveNavIndicatorSoon();
  if(t==='ekipe')renderTeam();
  if(t==='transferji')renderTransferji();
  if(t==='tekme')renderMatches();
  if(t==='liga'){if(_playerPhase!==ligaPhase)aggregatePlayers(ligaPhase);renderLeaders();}
  if(t==='starost')renderAge();
  if(t==='iskanje')doSearch();
  if(t==='lestvica'){renderStandings();renderTempo();renderEloTable();}
  if(t==='obisk')renderAttendance();
  if(t==='compare')renderPlayerCompare();
  if(t==='mvp')renderMVP();
  if(t==='race')initRaceChart();
  if(t==='sodniki')renderSodniki();
  if(t==='tehnicne')Tehnicne.show();
  if(t==='teamstats')renderTeamStats();
  if(t==='rekordi')renderRekordi();
  if(t==='mladi')renderMladi();
  SKL.nav(t);
  Tehnicne.context(t);
  if(t==='live')renderLiveTab();
  if(t==='obiski'){
    const iframe=document.getElementById('obiski-iframe');
    if(iframe.src==='about:blank')
      iframe.src='https://blazerculj-max.github.io/obiski-tekem/';
  }
  if(t==='liga'||t==='ekipe'){
    // Show/hide phase filters based on league
    const hasObstanek = currentLeague === 'liga2'; // samo 2. SKL ima ligo za obstanek
    const obstBtn = document.getElementById('lph-obstanek');
    if(obstBtn) obstBtn.style.display = hasObstanek ? '' : 'none';
    const phaseFilterEl = document.getElementById('phase-filter');
    if(phaseFilterEl){
      // Show/hide liga za obstanek option
      const obstOpt = phaseFilterEl.querySelector('option[value="Liga za obstanek"]');
      if(obstOpt) obstOpt.style.display = hasObstanek ? '' : 'none';
    }
  }
  if(t==='nerd'){if(!pbpLoaded)loadPBPData();else renderNerd();}
  if(t==='h2h')renderH2HTab();
  if(t==='belo')renderBElo();
  if(t==='napovedi')renderNapovedi();
  if(t==='power')renderPowerRanking();
  if(t==='pregled')renderPregled();
  if(t==='seznum')renderSeznum();
  // Modern polish: scroll-reveal + magnetic tilt on the active tab's cards
  const activeTab=document.getElementById('tab-'+t);
  requestAnimationFrame(()=>{
    try{
      applyReveal(activeTab);
      applyTilt('#tab-'+t+' .hcard, #tab-'+t+' .spotlight, #tab-'+t+' .fmatch');
    }catch(e){}
  });
}
function setMode(m){mode=m;document.getElementById('btn-tot').classList.toggle('active',m==='tot');document.getElementById('btn-avg').classList.toggle('active',m==='avg');renderTeam();}
function setLMin(n){lMin=n;[5,10,15].forEach(v=>document.getElementById('lmin'+v).classList.toggle('active',v===n));renderLeaders();}
let ligaPhase = 'all', regularMin=5;
function setLigaPhase(ph,render=true){
  if(ligaPhase==='all'||ligaPhase==='Redni del')regularMin=lMin;
  ligaPhase = ph;
  ['all','Redni del','playoff','Liga za obstanek'].forEach(p => {
    const btn = document.getElementById('lph-' + (p==='all'?'all':p==='Redni del'?'regular':p==='playoff'?'playoff':'obstanek'));
    if(btn) btn.classList.toggle('active', p === ph);
  });
  // Skrij/onemogči min tekem filter za končnico
  const isPlayoff = ph === 'playoff' || ph === 'Liga za obstanek';
  const minWrap = document.getElementById('liga-min-wrap');
  if(minWrap){
    minWrap.style.opacity = isPlayoff ? '0.35' : '1';
    minWrap.style.pointerEvents = isPlayoff ? 'none' : '';
    minWrap.title = isPlayoff ? 'Filter ni relevanten za končnico' : '';
  }
  lMin=isPlayoff?1:regularMin;
  minWrap.querySelectorAll('button').forEach(b=>b.disabled=isPlayoff);
  if(!render)return;
  aggregatePlayers(ph);
  _leaguePlayers = null; _tmAgg = {};
  renderLeaders();
}
function setLMode(m){lMode=m;document.getElementById('lbtn-avg').classList.toggle('active',m==='avg');document.getElementById('lbtn-tot').classList.toggle('active',m==='tot');renderLeaders();}
function setMinShots(){min2T=parseFloat(document.getElementById('min2t').value);min3T=parseFloat(document.getElementById('min3t').value);minPM=parseFloat(document.getElementById('minpm').value);renderLeaders();}
function toggleHeatmap(){heatmap=!heatmap;document.getElementById('btn-hm').classList.toggle('active',heatmap);renderTeam();}

// ═══ PRESTOPI — primerjava registracij dveh sezon (data/transfers.json) ═══
let _TRANSFERS=null, _trTried=false;
async function loadTransfers(){
  if(_TRANSFERS||_trTried)return _TRANSFERS;
  _trTried=true;
  try{
    const r=await fetch(seasonFileUrl('transfers'),{cache:'no-cache'});
    if(r.ok)_TRANSFERS=await r.json();
  }catch(e){}
  return _TRANSFERS;
}
// Od kod / kam — besedilo pod imenom.
function trStation(p, smer){
  const s=smer==='in'?p.from:p.to;
  // Premik znotraj istega kluba (mladinska ↔ članska) ni prestop.
  if(p.own) return s ? `znotraj kluba · ${s.comp}` : 'znotraj kluba';
  if(!s) return smer==='in' ? 'lani ni bil registriran v Sloveniji'
                            : 'letos ni registriran v Sloveniji';
  return `${smer==='in'?'iz':'v'} ${s.team} · ${s.comp}`;
}
function trPlayerRow(p, smer){
  const c = smer==='in' ? 'var(--green)' : 'var(--red)';
  const img=p.photo?`<img src="${LOCAL_IMG_BASE}${p.photo}.png" alt="" loading="lazy"
      style="width:30px;height:30px;border-radius:8px;object-fit:cover;background:var(--card2);flex-shrink:0"
      onerror="this.onerror=null;this.src='https://api.kzs.si/public/images/${p.photo}'">`
    :`<div style="width:30px;height:30px;border-radius:8px;background:var(--card2);flex-shrink:0"></div>`;
  return `<div style="display:flex;align-items:center;gap:10px;padding:8px 0;border-bottom:1px solid var(--border)">
    ${img}
    <div style="flex-grow:1;min-width:0">
      <div style="font-size:.85rem;font-weight:600;overflow:hidden;text-overflow:ellipsis;white-space:nowrap">${p.name}${p.born?` <span style="color:var(--mut);font-weight:400;font-family:var(--fm);font-size:.72rem">${p.born}</span>`:''}</div>
      <div style="font-size:.74rem;color:var(--sub);overflow:hidden;text-overflow:ellipsis;white-space:nowrap">${trStation(p,smer)}</div>
    </div>
    <span style="color:${c};font-family:var(--fm);font-size:.9rem;flex-shrink:0">${smer==='in'?'↘':'↗'}</span>
  </div>`;
}
function renderTransferji(){
  const wrap=document.getElementById('tr-wrap');
  if(!wrap)return;
  renderNovePrijave();
  if(!_TRANSFERS){
    wrap.innerHTML='<div class="empty">Nalagam prestope…</div>';
    loadTransfers().then(()=>{ if(_TRANSFERS)renderTransferji();
      else wrap.innerHTML='<div class="empty">Prestopi še niso na voljo.</div>'; });
    return;
  }
  const lg=_TRANSFERS.leagues[currentLeague];
  if(!lg){wrap.innerHTML='<div class="empty">Za to ligo ni podatkov o prestopih.</div>';return;}
  const lgColor=currentLeague==='liga1'?'#f97316':currentLeague==='liga2'?'#3b82f6':'#a855f7';
  const prevLbl=SEASON_NAMES[_TRANSFERS.prevSeasonId]||('S'+_TRANSFERS.prevSeasonId);
  const curLbl=SEASON_NAMES[_TRANSFERS.seasonId]||('S'+_TRANSFERS.seasonId);
  const tin=lg.teams.reduce((s,t)=>s+t.in.length,0), tout=lg.teams.reduce((s,t)=>s+t.out.length,0);

  let html=`<div style="margin-bottom:8px">
      <div style="font-size:.82rem;color:var(--sub);font-family:var(--fm);margin-top:4px">
        ${prevLbl} → ${curLbl} · ${tin} prišlo, ${tout} odšlo
      </div>
    </div>
    <div style="font-size:.78rem;color:var(--mut);line-height:1.5;margin-bottom:18px;max-width:760px">
      Primerjava prijavljenih igralcev obeh sezon. Kjer je igralec lani (ali letos) igral drugje v
      Sloveniji, je navedena ekipa in tekmovanje — tudi zunaj teh treh lig.
    </div>`;

  lg.teams.forEach(t=>{
    const color=TEAM_COLORS[t.name]||lgColor;
    // Dokler klub ni prijavil vsaj približno cele ekipe, so "odhodi" nezanesljivi:
    // večina jih je le še neregistriranih igralcev.
    const nepopoln = (t.squadNow||0) < 10 || (t.out.length >= (t.squadNow||0));
    html+=`<div style="background:var(--card);border:1px solid var(--border);border-radius:16px;padding:16px 18px;margin-bottom:14px">
      <div style="display:flex;align-items:center;gap:11px;margin-bottom:12px">
        ${teamLogoHtml(t.name,28)}
        <span style="font-size:1.02rem;font-weight:700">${t.name}</span>
        <span style="flex-grow:1"></span>
        <span style="font-family:var(--fm);font-size:.72rem;color:var(--green)">+${t.in.length}</span>
        <span style="font-family:var(--fm);font-size:.72rem;color:var(--red)">−${t.out.length}</span>
      </div>
      <div style="display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:18px">
        <div>
          <div style="font-family:var(--fm);font-size:.6875rem;letter-spacing:.09em;text-transform:uppercase;color:var(--green);margin-bottom:6px">Prišli</div>
          ${t.in.length?t.in.map(p=>trPlayerRow(p,'in')).join(''):'<div style="font-size:.78rem;color:var(--mut);padding:8px 0">Ni prihodov</div>'}
        </div>
        <div>
          <div style="font-family:var(--fm);font-size:.6875rem;letter-spacing:.09em;text-transform:uppercase;color:var(--red);margin-bottom:6px">Odšli</div>
          ${nepopoln?`<div style="font-size:.74rem;color:var(--mut);line-height:1.45;padding:8px 10px;margin-bottom:6px;border:1px dashed var(--border2);border-radius:8px">
              Klub ima za zdaj ${t.squadNow} ${t.squadNow===1?'prijavljenega':'prijavljenih'} — prijave še tečejo,
              zato spodnji seznam našteva tudi igralce, ki morda le še niso registrirani.
            </div>`:''}
          ${t.out.length?t.out.map(p=>trPlayerRow(p,'out')).join(''):'<div style="font-size:.78rem;color:var(--mut);padding:8px 0">Ni odhodov</div>'}
        </div>
      </div>
    </div>`;
  });
  wrap.innerHTML=html;
}

// ═══ NOVE PRIJAVE — kdo je bil prijavljen med sezono (data/prijave.json) ═══
// KZS datuma prijave ne objavi. scripts/nove_prijave.py si ob vsakem zagonu
// zapomni, kdaj je igralca prvič videl v sestavu — datum je zato natančen na
// en zagon (~6 ur). Šteje samo prijava po 1. krogu, ki ni del prve objave
// sestava ekipe; predsezonske prihode pokrijejo prestopi spodaj.
let _PRIJAVE=null, _prSezona=null;
async function loadPrijave(){
  if(_prSezona===_currentSeason)return _PRIJAVE;
  _prSezona=_currentSeason; _PRIJAVE=null;
  try{
    const r=await fetch(seasonFileUrl('prijave'),{cache:'no-cache'});
    if(r.ok)_PRIJAVE=await r.json();
  }catch(e){}
  return _PRIJAVE;
}
const _LIGA_KRATKO={liga1:'1. SKL',liga2:'2. SKL',liga3:'3. SKL'};
function _npDatum(iso){const d=new Date(iso);return `${d.getDate()}. ${d.getMonth()+1}.`;}
// "pred 3 dnevi" po koledarskih dneh (ne po 24 urah), da se ujema z datumom.
function _npPred(iso){
  const d=new Date(iso), z=new Date();
  const n=Math.round((new Date(z.getFullYear(),z.getMonth(),z.getDate())-new Date(d.getFullYear(),d.getMonth(),d.getDate()))/864e5);
  if(n<=0)return 'danes';
  if(n===1)return 'včeraj';
  return n===2?'pred 2 dnevoma':`pred ${n} dnevi`;
}
// Od kod je prišel — iz primerjave sezon (prestopi), če je že naložena.
// Kdor med prihodi ekipe ni, je bil lani registriran pri istem klubu:
// klub ga je le znova prijavil.
function _npOdKod(n){
  const lg=_TRANSFERS&&_TRANSFERS.leagues&&_TRANSFERS.leagues[currentLeague];
  const t=lg&&lg.teams.find(x=>normalizeTeamName(x.name)===normalizeTeamName(n.team));
  if(!t)return '';
  const p=t.in.find(x=>x.pid===n.pid);
  return p?trStation(p,'in'):'lani že v klubu';
}
function renderNovePrijave(){
  const wrap=document.getElementById('np-wrap');
  if(!wrap)return;
  if(_prSezona!==_currentSeason){
    wrap.innerHTML='';
    loadPrijave().then(()=>{ if(_PRIJAVE)renderNovePrijave(); });
    return;
  }
  const vrsta=(_PRIJAVE&&_PRIJAVE.nove&&_PRIJAVE.nove[currentLeague])||null;
  if(!vrsta){wrap.innerHTML='';return;}
  const zac=_PRIJAVE.zacetek&&_PRIJAVE.zacetek[currentLeague];
  const kartice=vrsta.map(n=>{
    const vir=n.photo?`${LOCAL_IMG_BASE}${n.photo}.png`:'';
    const foto=vir?`<img class="np-foto" src="${vir}" alt="" loading="lazy"
        onerror="this.onerror=null;this.src='https://api.kzs.si/public/images/${n.photo}'">`
      :'<div class="np-foto"></div>';
    // Statistika samo za ekipo, ki ga je prijavila — ne za drugo registracijo.
    const igr=(typeof P!=='undefined'&&P||[]).find(x=>x[F.pid]===n.pid&&normalizeTeamName(x[F.team])===normalizeTeamName(n.team));
    const st=igr&&igr[F.T]>0
      ?`<div class="np-st">${nTekem(igr[F.T])} · ${fmt(igr[F.toc]/igr[F.T])} toč.</div>`
      :'<div class="np-st ne">še ni igral</div>';
    const od=_npOdKod(n);
    const tudi=(n.tudi||[]).map(x=>`${x.team}${x.lg!==currentLeague?' ('+(_LIGA_KRATKO[x.lg]||x.lg)+')':''}`).join(', ');
    const meta=[n.born, n.natCode&&n.natCode!=='SI'?(n.nat||n.natCode):''].filter(Boolean).join(' · ');
    return `<div class="np-k${igr?' ima':''}"${igr?` onclick="openPlayerByPid(${n.pid})"`:''}>
      ${foto}
      <div class="np-tel">
        <div class="np-ime">${n.name}</div>
        ${meta?`<div class="np-meta">${meta}</div>`:''}
        <div class="np-ek">${teamLogoHtml(n.team,18)}<span>${n.team}</span></div>
        ${od?`<div class="np-od">${od}</div>`:''}
        ${tudi?`<div class="np-od">tudi v sestavu: ${tudi}</div>`:''}
        ${n.odjava?'':st}
      </div>
      <div class="np-desno">
        <div><div class="np-dat">${_npDatum(n.datum)}</div><div class="np-pred">${_npPred(n.datum)}</div></div>
        ${n.odjava?`<div class="np-odj">odjavljen ${_npDatum(n.odjava)}</div>`:''}
      </div>
    </div>`;
  }).join('');
  wrap.innerHTML=`<div class="pregled-sec-h vrsta-h" style="margin-top:4px">Nove prijave<span class="np-pod">${vrsta.length?`${nIgralcev(vrsta.length)} po 1. krogu`:''}</span></div>
    <div class="np-opomba">Igralci, ki so jih klubi prijavili med sezono. Datum je dan, ko se je igralec
      prvič pojavil v sestavu na KZS${zac?` (1. krog je končal ${_npDatum(zac)})`:''}.</div>
    ${vrsta.length?`<div class="np-mreza">${kartice}</div>`
      :'<div class="empty" style="margin-bottom:30px">Po 1. krogu ni bil prijavljen še noben nov igralec.</div>'}
    <div class="pregled-sec-h">Prihodi in odhodi</div>`;
}

// ═══ SESTAVI — prijavljeni igralci (data/rosters.json) ═══
// Statistika nastane šele iz odigranih tekem; sestavi obstajajo že prej.
// Zato je to edini vir imen in fotografij v predsezonskem obdobju.
// Obljuba na sezono: hkratni klici si delijo isti prenos, po menjavi sezone se
// naloži znova (prej je bil prvi neuspeh, npr. arhivska sezona brez sestavov, trajen).
let _ROSTERS=null, _rostersUrl=null, _rostersObljuba=null;
function loadRosters(){
  const url=seasonFileUrl('rosters');
  if(_rostersUrl===url)return _rostersObljuba;
  _rostersUrl=url; _ROSTERS=null;
  return _rostersObljuba=(async()=>{
    try{
      const r=await fetch(url,{cache:'no-cache'});
      if(r.ok)_ROSTERS=await r.json();
    }catch(e){}
    return _ROSTERS;
  })();
}
// Slovenščina ima štiri oblike: ednina (1), dvojina (2), množina (3–4)
// in rodilnik (5+). Oblike podamo v tem vrstnem redu. Pri sestavljenih
// številih (21, 22 …) slovenščina uporabi rodilnik, zato primerjamo
// natanko 1–4 in ne ostanka po deljenju.
function sklon(n,forms){
  if(n===1)return forms[0];
  if(n===2)return forms[1];
  if(n===3||n===4)return forms[2];
  return forms[3];
}
function sklonTujec(n){return sklon(n,['Tujec','Tujca','Tujci','Tujcev']);}
function nTekem(n){return `${n} ${sklon(n,['tekma','tekmi','tekme','tekem'])}`;}
// "iz 3 tekem" — ob povprecjih, da je jasno, iz kolikšnega vzorca so. Po treh
// kolih je 24,7 tocke na tekmo nekaj drugega kot po dvajsetih.
function izTekem(n){return n===1?'iz 1 tekme':`iz ${n} tekem`;}
function nIgralcev(n){return `${n} ${sklon(n,['igralec','igralca','igralci','igralcev'])}`;}
// Prvo ime skrčimo na začetnico, priimek ostane cel: "S. Knežević".
// Za ozke kartice, kjer bi polno ime odrezal tritočkovnik.
function kratkoIme(full){
  const parts=String(full||'').trim().split(/\s+/);
  if(parts.length<2)return full||'';
  return `${parts[0][0]}. ${parts[parts.length-1]}`;
}
// Sestav izbrane ekipe v trenutni ligi, ali null.
function rosterFor(teamName){
  const lg=_ROSTERS&&_ROSTERS.leagues&&_ROSTERS.leagues[currentLeague];
  if(!lg)return null;
  const n=normalizeTeamName(teamName);
  return lg.teams.find(t=>normalizeTeamName(t.name)===n)||null;
}
function renderRosterCard(teamName){
  const wrap=document.getElementById('team-hdr-wrap');
  const st=document.getElementById('st');
  const t=rosterFor(teamName);
  const color=TEAM_COLORS[teamName]||'#f97316';
  if(!t||!t.players.length){
    if(wrap)wrap.innerHTML='';
    if(st)st.innerHTML=`<tbody><tr><td class="empty" style="padding:26px">`+
      (t?`${teamName} še ni prijavil igralcev za sezono ${seasonLabel()}.`
        :`Sestavi za sezono ${seasonLabel()} še niso na voljo.`)+`</td></tr></tbody>`;
    return;
  }
  const yrs=t.players.map(p=>p.born).filter(Boolean);
  const povp=yrs.length?(new Date().getFullYear()-yrs.reduce((a,b)=>a+b,0)/yrs.length).toFixed(1):'—';
  const tujci=t.players.filter(p=>p.natCode&&p.natCode!=='SI').length;
  if(wrap)wrap.innerHTML=`
    <div class="team-hdr" style="--tc:${color}">
      <div class="team-hdr-logo">${teamLogoHtml(teamName,48)}</div>
      <div><div class="tname">${teamName}</div>
        <div class="tmeta">Prijavljeni sestav · sezona ${seasonLabel()}</div></div>
      <div class="tstats">
        <div class="ts"><div class="tsv" style="color:${color}">${t.players.length}</div><div class="tsl">Igralcev</div></div>
        <div class="ts"><div class="tsv" style="color:${color}">${povp}</div><div class="tsl">Povp. starost</div></div>
        <div class="ts"><div class="tsv" style="color:${color}">${tujci}</div><div class="tsl">${sklonTujec(tujci)}</div></div>
      </div>
    </div>`;
  const rows=t.players.map(p=>{
    const img=p.photo?`<img src="${LOCAL_IMG_BASE}${p.photo}.png" alt="" loading="lazy"
        style="width:34px;height:34px;border-radius:9px;object-fit:cover;background:var(--card2)"
        onerror="this.onerror=null;this.src='https://api.kzs.si/public/images/${p.photo}'">`
      :`<div style="width:34px;height:34px;border-radius:9px;background:var(--card2)"></div>`;
    const age=p.born?(new Date().getFullYear()-p.born):'';
    return `<tr>
      <td style="text-align:left;padding-left:14px">${img}</td>
      <td style="text-align:left;font-family:var(--fh);font-weight:600">${p.name}</td>
      <td>${p.born||'—'}</td>
      <td>${age||'—'}</td>
      <td style="text-align:left">${p.nat||'—'}</td>
      <td>${p.homegrown?'✓':''}</td>
    </tr>`;}).join('');
  if(st)st.innerHTML=`<thead><tr>
      <th style="text-align:left;padding-left:14px"></th>
      <th style="text-align:left">Igralec</th><th>Letnik</th><th>Starost</th>
      <th style="text-align:left">Državljanstvo</th><th>Domači</th>
    </tr></thead><tbody>${rows}</tbody>`;
}

// Namig o vodoravnem drsenju kaže samo, kadar tabela res presega okno —
// sicer bi uporabniku obljubljal stolpce, ki jih ni.
function osveziNamigDrsenja(){
  const tw=document.querySelector('.tw'), hint=document.querySelector('.tw-hint');
  if(!tw||!hint)return;
  requestAnimationFrame(()=>{
    hint.style.display = tw.scrollWidth > tw.clientWidth + 4 ? 'block' : 'none';
  });
}

function renderTeam(){
  // Pred prvo odigrano tekmo statistike ni — pokaži prijavljeni sestav.
  if(!Object.keys(matchStatsCache).length){
    const team=document.getElementById('team-sel')?.value;
    if(!team)return;
    if(_ROSTERS){renderRosterCard(team);}
    else loadRosters().then(()=>{ if(!Object.keys(matchStatsCache).length)renderRosterCard(team); });
    return;
  }
  // Re-aggregate with phase filter
  const phaseFilter = document.getElementById('phase-filter')?.value || 'all';
  aggregatePlayers(phaseFilter);
  _leaguePlayers = null; _tmAgg = {};
  const team=document.getElementById('team-sel').value;
  const minT=parseInt(document.getElementById('min-sel').value);
  const color=TEAM_COLORS[team]||'#f97316';
  let players=P.filter(p=>p[F.team]===team);
  if(minT>0)players=players.filter(p=>p[F.T]>=minT);

  const qual=players.filter(p=>p[F.T]>=pragTekem(5));
  let lPts=-1,lReb=-1,lAst=-1,lEfe=-1;
  let lpPlayer=null,lrPlayer=null,laPlayer=null,lePlayer=null;
  qual.forEach(p=>{
    const t=p[F.T];
    // Upoštevaj mode: avg = per game, tot = skupaj
    const valPts  = mode==='tot' ? p[F.toc] : p[F.toc]/t;
    const valReb  = mode==='tot' ? (p[F.nap]+p[F.obr]) : (p[F.nap]+p[F.obr])/t;
    const valAst  = mode==='tot' ? p[F.pod] : p[F.pod]/t;
    const valEfe  = mode==='tot' ? p[F.efe] : p[F.efe]/t;
    if(valPts>lPts){lPts=valPts;lpPlayer=p}
    if(valReb>lReb){lReb=valReb;lrPlayer=p}
    if(valAst>lAst){lAst=valAst;laPlayer=p}
    if(valEfe>lEfe){lEfe=valEfe;lePlayer=p}
  });

  if(sortCol>=0){
    const k=COLS[sortCol].k;
    players.sort((a,b)=>{let av=sortVal(a,k),bv=sortVal(b,k);if(typeof av==='string')return sortDir*(av.localeCompare(bv,'sl'));return sortDir*(av-bv);});
  }

  const allTm=P.filter(p=>p[F.team]===team);
  const tmPts=allTm.reduce((s,p)=>s+p[F.toc],0);
  const tmGames=Math.max(...allTm.map(p=>p[F.T]));
  const tmEfe=allTm.reduce((s,p)=>s+p[F.efe],0);
  document.getElementById('team-hdr-wrap').innerHTML=`
  <div class="team-hdr" style="--tc:${color}">
    <div class="team-hdr-logo">${teamLogoHtml(team,48)}</div>
    <div><div class="tname team-clickable" onclick="showTeamProfile('${team.replace(/'/g,"\\'")}')" style="cursor:pointer">${team}</div><div class="tmeta">${nIgralcev(allTm.length)} · ${nTekem(tmGames)}</div>${Court.teamStar(team)}</div>
    <div class="tstats">
      <div class="ts"><div class="tsv" style="color:${color}">${tmPts}</div><div class="tsl">Skupaj TOČ</div></div>
      <div class="ts"><div class="tsv" style="color:${color}">${fmt(tmPts/tmGames)}</div><div class="tsl">TOČ/TM</div></div>
      <div class="ts"><div class="tsv" style="color:${color}">${tmEfe}</div><div class="tsl">Skupaj EFE</div></div>
    </div>
  </div>`;

  // Heatmap ranges
  const hmInverse=new Set(['izg','pz']);
  const hmSkip=new Set(['name','T','fg2','fg3','met','pm']);
  let hmRange={};
  if(heatmap&&players.length>1){COLS.forEach(c=>{if(hmSkip.has(c.k))return;const vals=players.filter(p=>p[F.T]>0).map(p=>sortVal(p,c.k)).filter(v=>v>-999);if(vals.length<2)return;hmRange[c.k]={min:Math.min(...vals),max:Math.max(...vals)};});}
  function hmStyle(k,p){if(!heatmap||!hmRange[k])return '';const{min,max}=hmRange[k];if(max===min)return '';const raw=sortVal(p,k);if(raw<=-999)return '';let t=(raw-min)/(max-min);if(hmInverse.has(k))t=1-t;if(t<0.15||t>0.85){const op=(t>0.5?(t-0.15):((1-t)-0.15))*0.35;return t>0.5?'background:rgba(52,211,153,'+op.toFixed(2)+') !important':'background:rgba(248,113,113,'+op.toFixed(2)+') !important';}return '';}

  const hdrGrpRow=GRPS.map(g=>`<th colspan="${g.span}" class="gr ${g.cls}">${g.lbl}</th>`).join('');
  // Na telefonu klasična vrstica iz zapisnika: tekme, točke, SKUPNI skoki,
  // podaje, učinek. Prej je bil tu 'obr' (samo obrambni skoki), kar je brez
  // 'nap' zavajajoče — bralec to bere kot skoke.
  const MOBILE_COLS=['name','T','toc','sk','pod','efe'];
  const hdrRow=COLS.map((c,i)=>{let cls=c.k==='name'?'':'';if(sortCol===i)cls+=' '+(sortDir===1?'sd':'sa');if(!MOBILE_COLS.includes(c.k))cls+=' col-mob-hide';return `<th class="${cls}" title="${c.tip}" onclick="sortTeam(${i})" style="white-space:nowrap">${c.lbl}${c.tip&&c.tip.length>20?'<span class="th-q">?</span>':''}</th>`;}).join('');

  const rows=players.map(p=>{
    const pidx=P.indexOf(p);
    let cells=COLS.map((c,ci)=>{
      let val=c.fmt(p,mode);let cls='';
      if(c.k==='toc'&&p===lpPlayer)cls='lp';
      if(c.k==='sk'&&p===lrPlayer)cls='lr';
      if(c.k==='pod'&&p===laPlayer)cls='la';
      if(c.k==='efe'&&p===lePlayer)cls='le';
      const hs=hmStyle(c.k,p);
      if(!MOBILE_COLS.includes(c.k))cls+=' col-mob-hide';
      return `<td class="${cls}" style="${hs}">${val}</td>`;
    }).join('');
    const bornBadge=`<span class="pl-born" style="font-size:.6875rem;color:var(--mut);margin-left:6px;font-family:var(--fm)">${p[F.born]}</span>`;
    const trendHtml=renderMiniTrend(p[F.pid]);
    cells=cells.replace(`>${p[F.name]}<`,`><span class="pname-link" onclick="showPlayer(${pidx})">${p[F.name]}</span>${bornBadge}${trendHtml}<`);
    return `<tr>${cells}</tr>`;
  }).join('');

  document.getElementById('st').innerHTML=`<thead><tr class="grp-hdr-row">${hdrGrpRow}</tr><tr>${hdrRow}</tr></thead><tbody>${rows||'<tr><td colspan="25" class="empty">Ni podatkov</td></tr>'}</tbody>`;
  osveziNamigDrsenja();
}

function renderMiniTrend(pid){
  const log=playerGameLog[pid];
  if(!log||log.length<3)return '';
  const last5=log.slice(-5);
  // Use only positive efe for height scaling; negatives shown in red at min height
  const maxEfe=Math.max(...last5.map(g=>g.efe),1);
  const bars=last5.map(g=>{
    const h=g.efe>0?Math.max(4,Math.round(g.efe/maxEfe*16)):4;
    const col=g.efe>15?'#34d399':g.efe>8?'#facc15':g.efe>0?'#f97316':'#f87171';
    const tip=`K${g.round}: ${g.pts} točk · ${g.reb} sk · ${g.ast} ast · EFE: ${g.efe}`;
    return `<div style="width:4px;height:${h}px;background:${col};border-radius:1px;flex-shrink:0;cursor:default" title="${tip}"></div>`;
  }).join('');
  return `<span style="display:inline-flex;align-items:flex-end;gap:1px;margin-left:6px;vertical-align:middle">${bars}</span>`;
}

function sortTeam(i){if(sortCol===i)sortDir*=-1;else{sortCol=i;sortDir=-1;}renderTeam();}

// ═══════════════════════════════════════════════════
// RENDER MATCHES
// ═══════════════════════════════════════════════════
function getMatchPhaseName(m) {
  return m.competitions?.[0]?.competitionPhaseName || 'Redni del';
}

function regularMatches(){
  const team=document.getElementById('team-filter-m')?.value||'';
  return allMatches.filter(m=>{
    const ph=m.competitions?.[0]?.competitionPhaseName||'';
    return !['Četrtfinale','Polfinale','Finale','Osmina finala','Liga za obstanek'].includes(ph)
      &&(!team||normalizeTeamName(m.firstTeamName)===team||normalizeTeamName(m.secondTeamName)===team);
  });
}
function renderMatches(){
  try{renderFeaturedMatch();}catch(e){}
  if(matchTab==='playoff'){renderPlayoffMatches(document.getElementById('team-filter-m')?.value||'');return;}
  SKL.fixtures(regularMatches());
}

function renderPlayoffMatches(teamFilter){
  const pfPhases=['Osmina finala','Četrtfinale','Polfinale','Finale','Liga za obstanek'];
  const pfMs=allMatches.filter(m=>{
    const ph=m.competitions?.[0]?.competitionPhaseName||'';
    return pfPhases.includes(ph)&&(!teamFilter||m.firstTeamName===teamFilter||m.secondTeamName===teamFilter);
  });
  const avail=[...new Set(pfMs.map(m=>m.competitions?.[0]?.competitionPhaseName))].filter(Boolean);
  const ordered=pfPhases.filter(p=>avail.includes(p));
  if(!playoffPhaseFilter||!ordered.includes(playoffPhaseFilter))playoffPhaseFilter=ordered[0]||null;

  const phColors={'Osmina finala':'#60a5fa','Četrtfinale':'#a855f7','Polfinale':'#f97316','Finale':'#fbbf24','Liga za obstanek':'#ef4444'};
  const phWrap=document.getElementById('mt-playoff-phases');
  if(phWrap)phWrap.innerHTML=ordered.map(p=>`<button class="tb ${p===playoffPhaseFilter?'active':''}"
    style="${p===playoffPhaseFilter?'background:'+phColors[p]+';border-color:'+phColors[p]+';color:#fff':''}"
    onclick="playoffPhaseFilter='${p}';renderMatches()">${p}</button>`).join('');

  const phMs=pfMs.filter(m=>m.competitions?.[0]?.competitionPhaseName===playoffPhaseFilter)
    .sort((a,b)=>new Date(a.dateTime)-new Date(b.dateTime));
  const pw=document.getElementById('matches-playoff-wrap');
  if(pw)pw.innerHTML=phMs.length?`<div class="matches-grid">${phMs.map(m=>buildLiveCard(m,currentLeague)).join('')}</div>`:'<div class="empty">Ni tekem</div>';
}

function setMatchTab(tab){
  matchTab=tab;
  document.getElementById('mt-rd-wrap').style.display=tab==='rd'?'block':'none';
  document.getElementById('mt-playoff-wrap').style.display=tab==='playoff'?'block':'none';
  document.getElementById('mt-rd').classList.toggle('active',tab==='rd');
  document.getElementById('mt-pf').classList.toggle('active',tab==='playoff');
  renderMatches();
}

// Live PBP cache: matchId → [{period, gt, action, player, team, score}]
const livePbpCache = {};
let pbpRefreshTimer = null;

// Nadomestek, kadar lastnega PBP ni (posrednik odpove ali tekma še nima
// podatkov): uradni FIBA prikaz, ki ga CORS ne omejuje.
function fibaFallbackHtml(matchInfo){
  const fid=(matchInfo.fibaLiveStatsUrl||'').split('/').filter(Boolean).pop();
  if(!fid) return '<div class="empty">Play-by-play ni na voljo.</div>';
  return `<div style="text-align:center;margin-bottom:8px;font-size:.7rem;color:var(--mut)">
      Play-by-play prek FIBA LiveStats
    </div>
    <iframe src="https://fibalivestats.dcd.shared.geniussports.com/u/KZS/${fid}/pbp.html"
      style="width:100%;height:600px;border:none;border-radius:10px;background:#fff"
      loading="lazy"></iframe>
    <div style="text-align:center;margin-top:8px">
      <a href="${matchInfo.fibaLiveStatsUrl}" target="_blank" rel="noopener"
         style="font-size:.74rem">Odpri na FIBA LiveStats →</a>
    </div>`;
}

async function fetchLivePbp(matchInfo) {
  if(!matchInfo.fibaLiveStatsUrl) return [];
  const fibaId = matchInfo.fibaLiveStatsUrl.match(/\/([0-9]+)\/?$/)?.[1];
  if(!fibaId) return [];
  try {
    // Prej je sel ta zajem prek api.codetabs.com, ki je padel (522) in s tem
    // tiho ubil lasten play-by-play med zivimi tekmami — ostal je le FIBA
    // okvir. Zdaj gre prek istega posrednika kot boxscore.
    const res = await fetch(FIBA_PROXY + fibaId + '&t=' + Date.now());
    const d = await res.json();
    if(!d.pbp) return [];
    // Parse PBP events
    return d.pbp
      .filter(ev => ['2pt','3pt','freethrow','turnover','foul','rebound','block','steal'].includes(ev.actionType))
      .map(ev => ({
        period:  ev.periodType==='OVERTIME' ? 4+(+ev.period||1) : ev.period,
        gt:      ev.gt || '',
        action:  ev.actionType,
        sub:     ev.subType || '',
        success: ev.success,
        player:  (ev.firstName||'') + ' ' + (ev.familyName||''),
        tno:     ev.tno, // 1=home, 2=away
        // FIBA poslje pravi tekoci rezultat v s1/s2. Prej je bil tu izracun
        // iz "lead" plus minut z ure — nesmisel, ki pa ga nihce ni bral,
        // ker rezultata v izpisu sploh ni bilo. Zdaj ga pokazemo.
        s1:      ev.s1,
        s2:      ev.s2,
      }));
  } catch(e) { return []; }
}

// Current PBP quarter tab state
let pbpQuarterTab = 0; // 0 = auto (latest quarter)

function renderPbpFeed(events, t1, t2, c1, c2, liveScore) {
  if(!events.length) {
    return `<div class="empty" style="padding:20px">Play-by-play se nalaga...</div>`;
  }

  const subName = {
    dunk:'Zabijanje 🔥', drivinglayup:'Driving layup', layup:'Layup',
    reverselayup:'Reverse layup', tipinlayup:'Tip-in', jumpshot:'Jump shot',
    pullupjumpshot:'Pull-up', stepbackjumpshot:'Step-back', floatingjumpshot:'Floater',
    hookshot:'Hook shot', fadeaway:'Fadeaway', turnaroundjumpshot:'Turnaround',
    alleyoop:'Alley-oop 🙌', badpass:'Slaba podaja', ballhandling:'Izguba žoge',
    travel:'Korakanje', offensive:'Napad. skok', defensive:'Obr. skok',
    '3sec':'3 sekunde', ballhandling:'Vodenje žoge'
  };
  const actionEmoji = {
    '2pt':'🏀','3pt':'🎯','freethrow':'⚪','turnover':'❌','foul':'✋',
    'rebound':'💪','block':'🛑','steal':'💨'
  };
  const actionName = {
    '2pt':'2 točki','3pt':'3 točke','freethrow':'Prosta met',
    'turnover':'Izguba žoge','foul':'Napaka','rebound':'Skok',
    'block':'Blok','steal':'Ukradena žoga'
  };

  // Group by period
  const byPeriod = {};
  events.forEach(ev => {
    const p = ev.period || 1;
    if(!byPeriod[p]) byPeriod[p] = [];
    byPeriod[p].push(ev);
  });
  const periods = Object.keys(byPeriod).map(Number).sort((a,b)=>a-b);
  const maxPeriod = Math.max(...periods);

  // Auto-select LIVE tab for live, latest period for finished
  if(liveScore && !pbpQuarterTab) pbpQuarterTab = 'live';
  if(pbpQuarterTab === 0 || !byPeriod[pbpQuarterTab]) pbpQuarterTab = maxPeriod;

  // Store for tab re-render
  window._pbp = {events, t1, t2, c1, c2, ls: liveScore||{}};

  const ls = liveScore || {};
  const scoreHtml = ls.score1 !== undefined
    ? `<div style="font-family:var(--fh);font-size:2rem;text-align:center;margin-bottom:4px">
        <span style="color:${c1}">${ls.score1}</span>
        <span style="color:var(--mut);margin:0 8px">:</span>
        <span style="color:${c2}">${ls.score2}</span>
       </div>
       <div style="text-align:center;font-size:.75rem;color:var(--mut);margin-bottom:12px">
         Q${ls.quarter||'?'} · ${ls.time||''}
       </div>` : '';

  // Prej je bil pogoj le "liveScore", klicatelji pa podajo liveScores[id]||{}
  // — prazen objekt je resnicen, zato sta se oznaka 🔴 LIVE in opomba o
  // osvezevanju prikazali tudi pri koncanih tekmah, kjer se nic ne dogaja.
  const _zivo = !!(liveScore && (liveScore.isLive || liveScore.started) && !liveScore.ended);
  const liveTab = _zivo ? `<button onclick="pbpQuarterTab='live';document.getElementById('pbp-section').innerHTML=renderPbpFeed(events,t1,t2,c1,c2,liveScore)"
    style="background:${pbpQuarterTab==='live'?'#ef4444':'var(--card2)'};color:${pbpQuarterTab==='live'?'#fff':'var(--sub)'};border:1px solid ${pbpQuarterTab==='live'?'#ef4444':'var(--border2)'};border-radius:6px;padding:4px 10px;cursor:pointer;font-size:.72rem;font-weight:700">
    🔴 LIVE</button>` : '';

  // Period tabs
  const tabs = periods.map(p => {
    const label = p <= 4 ? 'Q'+p : 'OT'+(p-4);
    const isActive = p === pbpQuarterTab;
    return `<button onclick="pbpQuarterTab=${p};const w=window._pbp;document.getElementById('pbp-section').innerHTML=renderPbpFeed(w.events,w.t1,w.t2,w.c1,w.c2,w.ls)"
      style="background:${isActive?'var(--acc)':'var(--card2)'};color:${isActive?'#000':'var(--sub)'};
      border:1px solid ${isActive?'var(--acc)':'var(--border2)'};border-radius:6px;
      padding:4px 10px;cursor:pointer;font-size:.72rem;font-family:var(--fh);font-weight:700;min-width:36px">
      ${label}
    </button>`;
  }).join('');

  // Events for selected period — oldest at top (chronological)
  // For live tab: show all events newest-first
  const isLiveFeed = pbpQuarterTab === 'live';
  // FIBA events come chronologically → reverse = newest first
  const periodEvents = isLiveFeed
    ? [...events].reverse()
    : [...(byPeriod[pbpQuarterTab]||[])].reverse();

  const rows = periodEvents.map(ev => {
    const isHome = ev.tno === 1;
    const teamColor = isHome ? c1 : c2;
    const isDunk = ev.sub === 'dunk';
    const emoji = isDunk ? '🔥' : (shotEmoji[ev.sub] || actionEmoji[ev.action] || '•');
    const name = subName[ev.sub] || actionName[ev.action] || ev.action;
    const isMade = ev.success === 1;
    const isMissed = ev.success === 0 && (ev.action==='2pt'||ev.action==='3pt'||ev.action==='freethrow');
    const pts = ev.action==='3pt'&&isMade?'+3':ev.action==='2pt'&&isMade?'+2':ev.action==='freethrow'&&isMade?'+1':'';

    return `<div style="display:flex;align-items:center;gap:10px;padding:7px 12px;
      border-bottom:1px solid var(--border);opacity:${isMissed?0.55:1};
      ${isHome?'':'flex-direction:row-reverse;text-align:right'}">
      <div style="font-size:1rem;flex-shrink:0;width:22px;text-align:center">${emoji}</div>
      <div style="flex:1;min-width:0">
        <div style="font-size:.78rem;font-weight:600;color:${teamColor}">
          ${ev.player?.trim()||''}${isMissed?' <span style="color:#ef4444;font-size:.6875rem">✗</span>':''}
        </div>
        <div style="font-size:.6875rem;color:var(--mut)">${name} · ${ev.gt}</div>
      </div>
      ${pts?`<div style="flex-shrink:0;text-align:right">
        <div style="font-family:var(--fh);font-size:.9rem;color:#22c55e">${pts}</div>
        ${(ev.s1!==undefined&&ev.s1!==null)?`<div style="font-family:var(--fs);font-size:.6875rem;color:var(--mut);letter-spacing:-.02em">${ev.s1}:${ev.s2}</div>`:''}
      </div>`:''}
    </div>`;
  }).join('');

  return `${scoreHtml}
    <div style="padding:8px 12px;border-bottom:1px solid var(--border);display:flex;align-items:center;justify-content:space-between;flex-wrap:wrap;gap:6px">
      <div style="display:flex;gap:5px;flex-wrap:wrap">${liveTab}${tabs}</div>
      <span style="font-size:.6875rem;color:var(--mut)">${_zivo?'↻ 20s':'končano'}</span>
    </div>
    <div id="pbp-list-wrap" style="max-height:440px;overflow-y:auto">
      ${rows||'<div class="empty" style="padding:20px">Ni eventov</div>'}
    </div>`;
}

async function openMatch(matchId){
  matchId=Number(matchId);
  Court.stop();
  _routeWrite([currentLeague,'tekma',matchId]);
  const matchData=matchStatsCache[matchId];
  const matchInfo=allMatches.find(m=>m.id===matchId);
  if(!matchInfo)return;

  liveMatchId=matchId;
  if(!window._moLiveRerendered) window._moLiveRerendered=false;  // velja na odprtje
  pbpQuarterTab=0; // reset to latest quarter
  const overlay=document.getElementById('match-overlay');
  pokaziOverlay(overlay);
  document.body.style.overflow='hidden';

  const t1=matchInfo.firstTeamName,t2=matchInfo.secondTeamName;
  const c1=TEAM_COLORS[normalizeTeamName(t1)]||'#f97316',c2=TEAM_COLORS[normalizeTeamName(t2)]||'#3b82f6';
  const ls=liveScores[matchId]||{};
  const s1=ls.score1??matchInfo.firstTeamScore??0;
  const s2=ls.score2??matchInfo.secondTeamScore??0;
  const isLive=matchInfo.status==='LIVE'||ls.isLive;
  const date=datumTekme(matchInfo.dateTime,{weekday:'long',day:'numeric',month:'long',year:'numeric'});

  let momentumSVG='',boxScore='',pbpHtml='';
  if(matchData&&matchData.scoreChanges&&matchData.scoreChanges.length>0){
    const end=matchData.scoreChanges.at(-1);
    const ok=isLive||(end.score1===s1&&end.score2===s2);
    momentumSVG=ok?drawMomentum(matchData.scoreChanges,'#f77c38','#579ce6',t1,t2):'';
  }
  if(matchData){
    // Polje "po cetrtinah" le, kjer PBP obstaja (FIBA; 3. SKL ga nima).
    if(window._boxTekma!==matchId){ _boxIzbran=null; _boxCetrt=0; window._boxTekma=matchId; }
    _boxVir = (matchInfo.fibaLiveStatsUrl && currentLeague!=='liga3')
      ? ()=>((typeof pbpData!=='undefined'&&pbpData[matchId])||{}).pbp||null : null;
    boxScore=drawBoxScore(matchData,c1,c2);
  }

  // PBP za live in finished tekme. Zastavica lige pove, ali je FIBA feed za to
  // ligo sploh zapolnjen — sama prisotnost povezave ne zadosca (glej liga3).
  const _lgFiba = (typeof getLg==='function' ? getLg() : null);
  const hasFiba = !!matchInfo.fibaLiveStatsUrl && (!_lgFiba || _lgFiba.fiba !== false);
  // Koncana, a brez shranjene statistike -> podatke vzamemo iz FIBA.
  const _svezeKoncana = !matchData && !isLive && matchInfo.status==='FINISHED' && hasFiba;

  // Score display
  let scoreDisplay;
  if(isLive) {
    scoreDisplay = `<div class="mo-score" id="mo-score" style="color:#ef4444">${s1} : ${s2}</div>
      <div style="font-size:.75rem;color:#ef4444;text-align:center;margin-top:4px">
        <span style="animation:livePulse 1.2s infinite">●</span> Q${ls.quarter||'?'} · ${ls.time||''}
      </div>`;
  } else {
    scoreDisplay = `<div class="mo-score" id="mo-score">${matchInfo.status==='FINISHED'?s1+' : '+s2:'—'}</div>`;
  }

  overlay.innerHTML=`
  <div class="mo-modal">
    <button class="mo-close" aria-label="Zapri tekmo" onclick="closeMatch()">✕</button>
    <div class="mo-hero" style="--home:${barvaEkipe(t1)};--away:${barvaEkipe(t2)};--mo-grad:linear-gradient(135deg,${c1},${c2})">
      <div id="pl-tv-${matchId}">${Portal.clock(matchInfo)}</div><div class="mo-hero-row">
        <div class="mo-hero-team home">
          ${teamLogoHtml(t1,56)}
          <div class="mo-hero-tname">${t1}</div>
          ${matchInfo.status==='FINISHED'&&s1>s2?'<span class="mo-hero-wlabel">Zmaga</span>':''}
        </div>
        ${isLive
          ? `<div class="mo-hero-score live-glow" style="padding:4px 10px;border-radius:12px"><span class="sc">${s1}</span><span class="sep">:</span><span class="sc">${s2}</span></div>`
          : matchInfo.status==='FINISHED'
            ? `<div class="mo-hero-score"><span class="sc ${s1>s2?'win':'lose'}">${s1}</span><span class="sep">:</span><span class="sc ${s2>s1?'win':'lose'}">${s2}</span></div>`
            : `<div class="mo-hero-score"><span class="sep" style="font-size:2.4rem">VS</span></div>`}
        <div class="mo-hero-team away">
          ${teamLogoHtml(t2,56)}
          <div class="mo-hero-tname">${t2}</div>
          ${matchInfo.status==='FINISHED'&&s2>s1?'<span class="mo-hero-wlabel">Zmaga</span>':''}
        </div>
      </div>
      <div class="mo-hero-meta">${date}${brezUre(matchInfo.dateTime)?' · Ura še ni objavljena':''} · ${matchInfo.sportHallName||''} · ${getRoundLabel(matchInfo)}${matchInfo.attendance>0?' · '+matchInfo.attendance+' gledalcev':''}</div>
      ${(()=>{
        const yt=matchInfo.streams?.find(s=>s.type==='YOUTUBE'&&s.url);
        if(!yt)return '';
        const isLive3=matchInfo.status==='LIVE';
        return `<div style="margin-top:8px">
          <a href="https://www.youtube.com/watch?v=${yt.url}" target="_blank"
            style="display:inline-flex;align-items:center;gap:6px;background:#ff0000;color:#fff;padding:6px 14px;border-radius:8px;font-size:.75rem;font-weight:600;text-decoration:none">
            <svg width="14" height="14" viewBox="0 0 24 24" fill="white"><path d="M23 7s-.3-2-1.2-2.7c-1.1-1.2-2.4-1.2-3-1.3C16.4 3 12 3 12 3s-4.4 0-6.8.1c-.6.1-1.9.1-3 1.3C1.3 5 1 7 1 7S.7 9.1.7 11.2v2c0 2 .3 4.1.3 4.1s.3 2 1.2 2.7c1.1 1.2 2.6 1.1 3.3 1.2C7.2 21.3 12 21.3 12 21.3s4.4 0 6.8-.2c.6-.1 1.9-.1 3-1.3.9-.7 1.2-2.7 1.2-2.7s.3-2.1.3-4.1v-2C23.3 9.1 23 7 23 7z"/><polygon points="10 15 15 12 10 9 10 15" fill="white"/></svg>
            ${isLive3?'LIVE prenos na YouTube':matchInfo.status==='FINISHED'?'▶ Oglej si posnetek':'▶ Prenos na YouTube'}
          </a>
        </div>`;
      })()}
    </div>
    <div class="mo-body">
      <div class="pl-share">${Portal.share("tekma",matchId)}${matchInfo.status==='FINISHED'?Tehnicne.button('tekma',matchId):''}</div>${Court.tools(matchInfo)}
      <div class="mo-section" id="mo-facts"></div>
      ${Court.replay(matchInfo)|| (momentumSVG?`<div class="mo-section"><div class="mo-section-title">POTEK TEKME</div><div class="momentum-wrap">${momentumSVG}</div></div>`:'')}
      ${(()=>{
        // Prej sta bila med zivo tekmo OBA gumba (BOXSCORE in LIVE BOX)
        // oznacena kot 'active' in obe plosci sta imeli display:block —
        // izrisali sta se ena pod drugo. Zdaj je privzeto odprt natanko en
        // zavihek, in sicer boxscore, ostala dva pa sta na izbiro.
        const _pre = matchInfo.status!=='FINISHED' && !isLive;
        const _box = !!(boxScore||matchData||isLive||_svezeKoncana);
        const _priv = _box ? 'box' : (_pre ? 'preview' : (hasFiba ? 'pbp' : ''));
        // Ikone so odsle (smer A); ime v obicajnem zapisu namesto velikih crk.
        const g = (id,ikona,ime)=>`<button class="mo-tab${_priv===id?' active':''}" onclick="switchMatchTab(this,'mo-tab-${id}')">${ime}</button>`;
        let out='<div class="mo-tabs">';
        if(_pre)  out+=g('preview','','Napoved');
        if(_box)  out+=g('box','','Boxscore');
        // Play-by-play je doslej imel gumb samo med zivo tekmo, ceprav je
        // plosca nastala tudi pri koncanih — bil je nedosegljiv.
        if(hasFiba&&!_pre) out+=g('pbp','','Play-by-play');
        if(hasFiba&&matchInfo.status==='FINISHED') out+=g('meti','','Karta metov');
        if(hasFiba&&isLive) out+=g('livebox','','FIBA Live');
        return out+'</div>';
      })()}
      ${matchInfo.status!=='FINISHED'&&!isLive?`<div id="mo-tab-preview" class="mo-tab-panel" style="display:${(boxScore||matchData||isLive)?'none':'block'}">${renderMatchPreview(matchInfo,c1,c2)}</div>`:''}
      ${boxScore||matchData||isLive||_svezeKoncana?`<div id="mo-tab-box" class="mo-tab-panel" style="display:block"><div class="mo-section" id="mo-box-inner">${boxScore||'<div class="empty">Nalagam boxscore...</div>'}</div></div>`:''}
      ${(()=>{
        if(!hasFiba||!isLive)return '';
        const _fid=(matchInfo.fibaLiveStatsUrl||'').split('/').filter(Boolean).pop();
        return `<div id="mo-tab-livebox" class="mo-tab-panel" style="display:none">
          <div style="text-align:center;margin-bottom:8px;font-size:.7rem;color:var(--mut)">
            🔴 Live boxscore via FIBA LiveStats
          </div>
          <iframe
            src="https://fibalivestats.dcd.shared.geniussports.com/u/KZS/${_fid}/bs.html"
            style="width:100%;height:600px;border:none;border-radius:10px;background:#fff"
            loading="lazy">
          </iframe>
        </div>`;
      })()}
      ${hasFiba?`<div id="mo-tab-pbp" class="mo-tab-panel" style="display:${(boxScore||matchData||isLive)||(matchInfo.status!=='FINISHED'&&!isLive)?'none':'block'}"><div id="pbp-section"><div class="empty">Nalagam play-by-play...</div></div></div>`:''}
      ${hasFiba&&matchInfo.status==='FINISHED'?`<div id="mo-tab-meti" class="mo-tab-panel" data-mid="${matchInfo.id}" style="display:none"><div class="mo-section" id="km-tekma"><div class="empty">Nalagam mete…</div></div></div>`:''}
      ${!boxScore&&!matchData&&!hasFiba&&matchInfo.status==='FINISHED'?`<div class="empty">Statistika ni na voljo</div>`:''}
    </div>
  </div>`;
  // Okno je ze odprto (osvezitev ob zacetku zive tekme) — vsebino zamenjamo
  // brez ponovne vstopne animacije, sicer bi modal poskocil.
  if(window._moTiho){ window._moTiho=false; const pn=overlay.firstElementChild; if(pn) pn.style.animation='none'; }

  if(!window._moLiveRerendered)overlay.firstElementChild.scrollTop=0;
  renderMatchFacts(matchId, c1, c2);

  // Tekma je koncana, uradnega zapisnika pa se ni v nasih podatkih. FIBA ima
  // koncni boxscore ze ob zadnjem pisku, mi pa smo doslej cakali na Akcijo —
  // izmerjeno 3.10.2026: tekma se je koncala ob 17:15 UTC, podatki so prisli
  // ob 20:54, torej 3,5 ure praznega boxscorea. Zdaj ga pokazemo takoj.
  if(_svezeKoncana) startLiveBoxScore(matchId, c1, c2, true);

  // Živa tekma: lasten boxscore namesto FIBA okvirja. V okvir ne moremo seči,
  // zato v njem ni mogoče klikniti na igralca — KZS pa ima na
  // /matches/{id}/stats odprt CORS in isto strukturo kot končane tekme.
  // Če vrne prazno (statistika še ne teče), ostane spodaj FIBA okvir.
  if(isLive && !boxScore) startLiveBoxScore(matchId, c1, c2);

  // Fetch PBP if no box score
  if(!boxScore && hasFiba && (isLive||matchInfo.status==='FINISHED')) {
    const events = await fetchLivePbp(matchInfo);
    if(liveMatchId!==matchId)return;
    livePbpCache[matchId] = events;
    const pbpSection = document.getElementById('pbp-section');
    if(pbpSection) {
      // Lasten PBP potrebuje CORS posrednika (FIBA ne pošilja glave). Kadar
      // posrednik odpove, ne pustimo praznega zavihka — pokažemo uradni FIBA
      // okvir, ki deluje brez posrednika (iframe ni omejen s CORS).
      pbpSection.innerHTML = events.length
        ? renderPbpFeed(events, t1, t2, c1, c2, ls)
        : fibaFallbackHtml(matchInfo);
      pbpSection.dataset.filled = '1';
    }

    // Auto-refresh PBP every 20s for live matches
    if(isLive) {
      if(pbpRefreshTimer) clearInterval(pbpRefreshTimer);
      pbpRefreshTimer = setInterval(async () => {
        // Check if overlay still open for this match
        const overlayVisible = document.getElementById('match-overlay')?.style.display !== 'none';
        if(!overlayVisible || liveMatchId !== matchId) {
          clearInterval(pbpRefreshTimer);
          pbpRefreshTimer = null;
          return;
        }
        if(document.hidden) return;            // glej opombo pri boxscoreu
        // Po koncu tekme se play-by-play ne spreminja vec.
        if(typeof liveScores!=='undefined' && liveScores[matchId] && liveScores[matchId].ended){
          clearInterval(pbpRefreshTimer); pbpRefreshTimer = null; return;
        }
        try {
          const newEvents = await fetchLivePbp(matchInfo);
          if(newEvents && newEvents.length > 0) livePbpCache[matchId] = newEvents;
        } catch(e) { /* ignore fetch errors, keep showing cached */ }

        const sec = document.getElementById('pbp-section');
        const currentLs = liveScores[matchId] || ls;
        if(sec) {
          sec.innerHTML = renderPbpFeed(
            livePbpCache[matchId]||[], t1, t2, c1, c2, currentLs);
        }
        // Update score display in overlay
        const moScore = document.getElementById('mo-score');
        if(moScore && currentLs.score1 !== undefined) {
          moScore.innerHTML = `<span style="color:#ef4444">${currentLs.score1} : ${currentLs.score2}</span>`;
          const timeEl = moScore.nextElementSibling;
          if(timeEl) timeEl.textContent = `Q${currentLs.quarter||'?'} · ${currentLs.time||''}`;
        }
      }, 20000);
    }
  }
}

function closeMatch(){Court.stop();skrijOverlay('match-overlay');document.body.style.overflow='';_routeWrite(Tehnicne.returnPath(_routeTab()));liveMatchId=null;if(pbpRefreshTimer){clearInterval(pbpRefreshTimer);pbpRefreshTimer=null;}if(liveBoxTimer){clearInterval(liveBoxTimer);liveBoxTimer=null;}window._moLiveRerendered=false;}

function drawMomentum(changes,c1,c2,t1,t2){
  const w=matchMedia("(max-width:640px)").matches?340:600,h=154,pad=23;
  const maxMin=changes[changes.length-1].minute;
  const allScores=[...changes.map(c=>c.score1),...changes.map(c=>c.score2)];
  const maxScore=Math.max(...allScores,1);
  const scaleX=m=>(m/maxMin)*(w-pad*2)+pad;
  const scaleY=s=>h-pad-(s/maxScore)*(h-pad*2);

  let path1='',path2='';
  changes.forEach((c,i)=>{
    const x=scaleX(c.minute),y1=scaleY(c.score1),y2=scaleY(c.score2);
    path1+=(i===0?`M${x},${y1}`:`L${x},${y1}`);
    path2+=(i===0?`M${x},${y2}`:`L${x},${y2}`);
  });

  // Quarter lines
  const qtrs=[10,20,30,40].filter(q=>q<maxMin);
  const qtrLines=qtrs.map(q=>`<line x1="${scaleX(q)}" y1="${pad}" x2="${scaleX(q)}" y2="${h-pad}" stroke="var(--border2)" stroke-width="1" stroke-dasharray="3,3"/>`).join('');

  // Final score labels
  const lastC=changes[changes.length-1];

  // Area fill paths (down to baseline)
  const baseY=h-pad;
  let area1=path1+`L${scaleX(maxMin)},${baseY}L${scaleX(0)},${baseY}Z`;
  let area2=path2+`L${scaleX(maxMin)},${baseY}L${scaleX(0)},${baseY}Z`;
  const gid='mg'+Math.random().toString(36).slice(2,7);
  return `<svg viewBox="0 0 ${w} ${h}" style="width:100%;display:block">
    <defs>
      <linearGradient id="${gid}1" x1="0" y1="0" x2="0" y2="1">
        <stop offset="0%" stop-color="${c1}" stop-opacity="0.22"/>
        <stop offset="100%" stop-color="${c1}" stop-opacity="0"/>
      </linearGradient>
      <linearGradient id="${gid}2" x1="0" y1="0" x2="0" y2="1">
        <stop offset="0%" stop-color="${c2}" stop-opacity="0.22"/>
        <stop offset="100%" stop-color="${c2}" stop-opacity="0"/>
      </linearGradient>
    </defs>
    ${qtrLines}
    <line x1="${pad}" y1="${scaleY(0)}" x2="${w-pad}" y2="${scaleY(0)}" stroke="var(--border2)" stroke-width="1"/>
    <path d="${area1}" fill="url(#${gid}1)" stroke="none"/>
    <path d="${area2}" fill="url(#${gid}2)" stroke="none"/>
    <path d="${path1}" fill="none" stroke="${c1}" stroke-width="2.5" stroke-linejoin="round" style="filter:drop-shadow(0 0 3px ${c1}66)"/>
    <path d="${path2}" fill="none" stroke="${c2}" stroke-width="2.5" stroke-linejoin="round" style="filter:drop-shadow(0 0 3px ${c2}66)"/>
    <circle cx="${scaleX(lastC.minute)}" cy="${scaleY(lastC.score1)}" r="4" fill="${c1}"/>
    <circle cx="${scaleX(lastC.minute)}" cy="${scaleY(lastC.score2)}" r="4" fill="${c2}"/>
    <text x="${pad}" y="${pad-8}" font-size="11" fill="${c1}" font-family="Inter,sans-serif">${t1.split(' ').pop()}</text>
    <text x="${w-pad}" y="${pad-8}" font-size="11" fill="${c2}" text-anchor="end" font-family="Inter,sans-serif">${t2.split(' ').pop()}</text>
    ${qtrs.map(q=>`<text x="${scaleX(q)}" y="${h-6}" font-size="11" fill="var(--mut)" text-anchor="middle" font-family="Inter,sans-serif">Q${q/10}</text>`).join('')}
  </svg>`;
}

// ── Potek tekme na enem mestu: cetrtine, najdaljsi niz, najvecja prednost ──
// Viri po zanesljivosti:
//   cetrtine   KZS scoreChanges (kumulativni rezultat po minutah) — edini, ki
//              deluje tudi za 3. SKL; med zivo tekmo FIBA pN_score
//   niz        PBP (natancno do meta). Kjer PBP ni, niza ne pokazemo.
//   prednost   scoreChanges oziroma FIBA — povsod
function _cetrtineIzScoreChanges(sc, konA, konB){
  if(!sc || !sc.length) return null;
  const pri = m => (sc.find(x=>x.minute===m) || null);
  const meje = [10,20,30,40].map(pri);
  if(meje.some(x=>!x)) return null;
  const out=[]; let p1=0,p2=0;
  meje.forEach((x,i)=>{ out.push({ime:'Q'+(i+1), a:x.score1-p1, b:x.score2-p2}); p1=x.score1; p2=x.score2; });

  // scoreChanges zabelezi minute 1-40, zato se vsota cetrtin pri dveh vrstah
  // tekem ne ujema s koncnim rezultatom. Razliko znamo pripisati nedvoumno:
  //   p1===p2  po 40. minuti je bilo izenaceno -> sledil je podaljsek, ki ga
  //            KZS ne zapisuje (preverjeno: ZKK Maribor 78:78 -> 93:88)
  //   drugace  podaljska ni moglo biti, torej so manjkajoce tocke padle v
  //            zadnji minuti rednega dela, se vedno v Q4 (Hidria 93:97 -> 98:97)
  // Brez tega bi stolpec SKUPAJ nasprotoval rezultatu v naslovu tekme.
  if(typeof konA==='number' && typeof konB==='number'){
    const dA=konA-p1, dB=konB-p2;
    if(dA||dB){
      if(p1===p2) out.push({ime:'POD', a:dA, b:dB});
      else { out[3].a+=dA; out[3].b+=dB; }
    }
  }
  return out;
}
function _cetrtineIzFibe(d){
  const t1=((d||{}).tm||{})['1']||{}, t2=((d||{}).tm||{})['2']||{};
  const out=[];
  for(let i=1;i<=8;i++){
    const a=t1['p'+i+'_score'], b=t2['p'+i+'_score'];
    if(a===undefined||b===undefined) break;
    if(i>4 && !a && !b) break;              // podaljska ni bilo
    out.push({ime:i<=4?('Q'+i):('P'+(i-4)), a:a||0, b:b||0});
  }
  return out.length?out:null;
}
// Najdaljsi niz zaporednih tock ene ekipe. Gremo KRONOLOSKO: zapis PBP je
// obrnjen (najnovejsi dogodek prvi), zato bi sicer zabelezili konec niza
// namesto zacetka.
function _najdaljsiNiz(pbp){
  if(!pbp||!pbp.length) return null;
  let naj=null, tek={tno:null,pts:0,od:null,period:null};
  const koncaj=()=>{ if(tek.tno!==null && (!naj || tek.pts>naj.pts)) naj={...tek}; };
  [...pbp].reverse().forEach(ev=>{
    if(!['2pt','3pt','freethrow'].includes(ev.actionType) || ev.success!==1) return;
    const p = ev.actionType==='3pt'?3:ev.actionType==='2pt'?2:1;
    if(tek.tno===null || tek.tno===ev.tno){
      // period zabelezimo ob ZACETKU niza in ga ne posodabljamo: niz pogosto
      // sega cez konec cetrtine (preverjeno: 13:0 Ilirije se je zacel 38 s
      // pred koncem Q3), zato bi sicer pisalo, da se je zgodil v naslednji.
      if(tek.tno===null) tek={tno:ev.tno,pts:0,od:ev.gt,period:ev.period};
      tek.pts+=p;
    } else {
      koncaj();
      tek={tno:ev.tno,pts:p,od:ev.gt,period:ev.period};
    }
  });
  koncaj();
  return (naj && naj.pts>=6) ? naj : null;
}
function _najvecjaPrednost(sc, konA, konB){
  if(!sc||!sc.length) return null;
  let a=0,b=0;
  const vzemi=(x,y)=>{ const d=(x||0)-(y||0); if(d>a)a=d; if(-d>b)b=-d; };
  sc.forEach(x=>vzemi(x.score1,x.score2));
  // scoreChanges se konca pri 40. minuti, zato podaljska ne vidi. Koncni izid
  // poznamo, zato ga upostevamo — tako prikazana prednost nikoli ni manjsa od
  // razlike, s katero se je tekma koncala.
  vzemi(konA,konB);
  return (a||b) ? {a,b} : null;
}

function _factsHtml(t1,t2,c1,c2,cetrtine,niz,prednost){
  if(!cetrtine && !niz && !prednost) return '';
  const kratko = n => TEAM_SHORT[normalizeTeamName(n)] || n;
  let h = cetrtine?'<div class="mo-section-title">Rezultat po četrtinah</div>':'';
  if(cetrtine){
    const vsotaA=cetrtine.reduce((s,q)=>s+q.a,0), vsotaB=cetrtine.reduce((s,q)=>s+q.b,0);
    h += '<div style="overflow-x:auto"><table class="st" style="font-size:.76rem">'
      + '<thead><tr><th style="text-align:left;padding-left:8px">EKIPA</th>'
      + cetrtine.map(q=>`<th>${q.ime}</th>`).join('') + '<th>SKUPAJ</th></tr></thead><tbody>'
      + `<tr><td style="text-align:left;padding-left:8px;color:${c1};font-weight:600">${kratko(t1)}</td>`
      + cetrtine.map(q=>`<td style="${q.a>q.b?'font-weight:700':'opacity:.6'}">${q.a}</td>`).join('')
      + `<td style="font-weight:700;font-family:var(--fd);font-size:1.15rem">${vsotaA}</td></tr>`
      + `<tr><td style="text-align:left;padding-left:8px;color:${c2};font-weight:600">${kratko(t2)}</td>`
      + cetrtine.map(q=>`<td style="${q.b>q.a?'font-weight:700':'opacity:.6'}">${q.b}</td>`).join('')
      + `<td style="font-weight:700;font-family:var(--fd);font-size:1.15rem">${vsotaB}</td></tr>`
      + '</tbody></table></div>';
  }
  const kosi=[];
  if(niz){
    const ekipa = niz.tno===1 ? t1 : t2;
    const barva = niz.tno===1 ? c1 : c2;
    kosi.push(`<div><div style="font-family:var(--fs);font-size:1.5rem;font-weight:700;color:${barva}">${niz.pts}:0</div>`
      + `<div style="font-size:.6875rem;color:var(--mut);letter-spacing:.1em;text-transform:uppercase">najdaljši niz · ${kratko(ekipa)} · ${niz.period>4?'POD':'Q'+niz.period}</div></div>`);
  }
  if(prednost){
    kosi.push(`<div><div style="font-family:var(--fs);font-size:1.5rem;font-weight:700;color:${c1}">+${prednost.a}</div>`
      + `<div style="font-size:.6875rem;color:var(--mut);letter-spacing:.1em;text-transform:uppercase">največ ${kratko(t1)}</div></div>`);
    kosi.push(`<div><div style="font-family:var(--fs);font-size:1.5rem;font-weight:700;color:${c2}">+${prednost.b}</div>`
      + `<div style="font-size:.6875rem;color:var(--mut);letter-spacing:.1em;text-transform:uppercase">največ ${kratko(t2)}</div></div>`);
  }
  if(kosi.length) h += `<div style="display:flex;gap:28px;flex-wrap:wrap;margin-top:14px;padding-top:14px;border-top:1px solid var(--border)">${kosi.join('')}</div>`;
  return h;
}

// Koncana tekma: vse iz nasih podatkov.
function renderMatchFacts(matchId, c1, c2){
  const el=document.getElementById('mo-facts'); if(!el) return;
  const mi=allMatches.find(m=>m.id===matchId); if(!mi) return;
  const md=matchStatsCache[matchId]||{};
  const end=md.scoreChanges?.at(-1);
  const known=end&&((end.score1===mi.firstTeamScore&&end.score2===mi.secondTeamScore)||end.score1===end.score2);
  const cetrtine=known?_cetrtineIzScoreChanges(md.scoreChanges, mi.firstTeamScore, mi.secondTeamScore):null;
  const prednost=known?_najvecjaPrednost(md.scoreChanges, mi.firstTeamScore, mi.secondTeamScore):null;
  const niz=_najdaljsiNiz((pbpData[matchId]||{}).pbp);
  el.innerHTML=_factsHtml(mi.firstTeamName,mi.secondTeamName,c1,c2,cetrtine,niz,prednost);

  // Niz potrebuje PBP, ki ga ob odprtju tekme se ni — nalozi ga sele zavihek
  // Nerd stats. Cetrtin ne zadrzujemo zaradi tega: izrisemo jih takoj, niz pa
  // dopolnimo, ko podatki pridejo. Datoteka je navadno ze v predpomnilniku,
  // zato je to pogosto trenutno.
  const lg=(typeof getLg==='function')?getLg():null;
  if(!niz && !pbpLoaded && !(lg && lg.fiba===false)){
    try{
      loadPBPData();
      let n=0;
      const t=setInterval(()=>{
        if(++n>40){ clearInterval(t); return; }
        if(!pbpLoaded) return;
        clearInterval(t);
        if(liveMatchId!==matchId) return;          // uporabnik je medtem zaprl
        const nov=_najdaljsiNiz((pbpData[matchId]||{}).pbp);
        if(nov && document.getElementById('mo-facts'))
          document.getElementById('mo-facts').innerHTML=
            _factsHtml(mi.firstTeamName,mi.secondTeamName,c1,c2,cetrtine,nov,prednost);
        // boxscore ponovno: zdaj ve za podaljske (gumb POD) in ima podatke za cetrtine
        try{ if(_boxVir && _boxVir()) _boxPrerisi(); }catch(e){}
      },200);
    }catch(e){}
  }
}

// Ziva tekma: cetrtine in niz iz FIBA payloada, ki ga boxscore ze prinese.
function renderMatchFactsLive(matchId, c1, c2, d){
  const el=document.getElementById('mo-facts'); if(!el||!d) return;
  const mi=allMatches.find(m=>m.id===matchId); if(!mi) return;
  const cetrtine=_cetrtineIzFibe(d);
  const niz=_najdaljsiNiz(_bxNormPeriode(d.pbp));
  // Prednost iz tekocega rezultata v PBP (s1/s2) — scoreChanges med tekmo ni.
  let prednost=null;
  if(d.pbp && d.pbp.length){
    let a=0,b=0;
    d.pbp.forEach(e=>{ const x=(e.s1||0)-(e.s2||0); if(x>a)a=x; if(-x>b)b=-x; });
    if(a||b) prednost={a,b};
  }
  el.innerHTML=_factsHtml(mi.firstTeamName,mi.secondTeamName,c1,c2,cetrtine,niz,prednost);
}

// ── Živi boxscore ──────────────────────────────────────────────────────────
// Med tekmo smo doslej prikazovali FIBA okvir (bs.html). Ta deluje, a je tuja
// stran v iframeu: vanjo ne moremo poseči, zato v njej ni mogoče klikniti na
// igralca in se ne ujema z videzom ostalega. KZS ima na /matches/{id}/stats
// odprt CORS (access-control-allow-origin: *) in vrne isto strukturo kot za
// končane tekme, zato lahko izrišemo svojega.
//
// OPOZORILO: ali KZS te številke med tekmo res sproti osvežuje, ni bilo
// mogoče preveriti — ob pisanju ni tekla nobena tekma. Če vrne prazno, se
// tiho ohrani FIBA okvir, ki je bil tu prej.
let liveBoxTimer = null;

// FIBA ima druga imena polj kot KZS. Namesto da bi pisali drug izris, podatke
// preslikamo v obliko, ki jo drawBoxScore ze pozna — tako sta zivi in koncni
// boxscore videti enako in se ne moreta razsti.
function _fibaMin(s){                       // "8:00" -> 8
  if(!s) return 0;
  const [m,sec]=String(s).split(':');
  return (parseInt(m)||0) + (parseInt(sec)||0)/60;
}
function _fibaToBox(d){
  const najdi = (typeof makePlayerFinder==='function' && typeof P!=='undefined' && P && P.length)
    ? makePlayerFinder() : null;
  const ekipa = (t)=>({
    teamName: t.name || '',
    playerStats: Object.values(t.pl||{}).map(p=>{
      // KZS pid ni v FIBA podatkih; poiscemo ga po imenu z istim iskalnikom
      // kot BFF, da je igralec klikljiv tudi med tekmo.
      let pid = 0;
      if(najdi){ const f=najdi({familyName:p.familyName, firstName:p.firstName}); if(f) pid=f.p[F.pid]; }
      const zgresenimMeti=(p.sFieldGoalsAttempted-p.sFieldGoalsMade)+(p.sFreeThrowsAttempted-p.sFreeThrowsMade);
      const pir=(p.sPoints+p.sReboundsTotal+p.sAssists+p.sSteals+p.sBlocks+p.sFoulsOn)
               -(zgresenimMeti+p.sTurnovers+p.sBlocksReceived+p.sFoulsPersonal);
      return {
        playerId: pid,
        matchTeamPlayerFirstname: p.firstName||'',
        matchTeamPlayerLastname: p.familyName||'',
        played: true,
        startingLineup: !!p.starter,
        minutes: _fibaMin(p.sMinutes),
        points: p.sPoints||0,
        offensiveRebounds: p.sReboundsOffensive||0,
        defensiveRebounds: p.sReboundsDefensive||0,
        assists: p.sAssists||0,
        twoPM: p.sTwoPointersMade||0,   twoPA: p.sTwoPointersAttempted||0,
        threePM: p.sThreePointersMade||0, threePA: p.sThreePointersAttempted||0,
        fTM: p.sFreeThrowsMade||0,      fTA: p.sFreeThrowsAttempted||0,
        steals: p.sSteals||0, turnovers: p.sTurnovers||0,
        efficiencyCustom: pir
      };
    })
  });
  const tm=d.tm||{};
  if(!tm['1']||!tm['2']) return null;
  return { firstTeam: ekipa(tm['1']), secondTeam: ekipa(tm['2']) };
}
async function _fetchLiveBox(matchId){
  // 1) FIBA prek lastnega posrednika — edini vir, ki MED tekmo res zivi.
  //    Preverjeno 3.10.2026 sredi tekme: KZS je takrat vracal status
  //    SCHEDULED, 0 igralcev in same nicle, FIBA pa polno statistiko.
  const mi = (typeof allMatches!=='undefined'&&allMatches) ? allMatches.find(m=>m.id===matchId) : null;
  const fid = mi && (mi.fibaLiveStatsUrl||'').match(/\/([0-9]+)\/?$/)?.[1];
  if(fid){
    try{
      const r = await fetch(FIBA_PROXY+fid+'&t='+Date.now());
      if(r.ok){
        const d = await r.json();
        const box = _fibaToBox(d);
        const n = box ? (box.firstTeam.playerStats.length + box.secondTeam.playerStats.length) : 0;
        // Surovi payload pripnemo: cetrtine in niz sta v njem, drugega zajema
        // zanju ne delamo.
        if(n){ box._fiba = d; return box; }
      }
    }catch(e){}
  }
  // 2) KZS — deluje sele po koncu tekme, a takrat je natancnejsi (pravi pid).
  try{
    const r = await fetch(`${API}/matches/${matchId}/stats?t=`+Date.now());
    if(!r.ok) return null;
    const j = await r.json();
    const d = j && (j.data || j);
    if(!d || !d.firstTeam || !d.secondTeam) return null;
    const n = (d.firstTeam.playerStats||[]).length + (d.secondTeam.playerStats||[]).length;
    return n ? d : null;
  }catch(e){ return null; }
}
// enkrat=true: tekma je koncana, podatek se ne spreminja vec — izrisemo ga en
// sam cas in ne postavljamo casovnika.
async function startLiveBoxScore(matchId, c1, c2, enkrat){
  if(liveBoxTimer){ clearInterval(liveBoxTimer); liveBoxTimer=null; }
  const paint = async ()=>{
    // Modal je lahko medtem zaprt ali odprt na drugi tekmi.
    if(liveMatchId !== matchId){ if(liveBoxTimer){clearInterval(liveBoxTimer);liveBoxTimer=null;} return; }
    if(enkrat){
      const el0=document.getElementById('mo-box-inner');
      const d0=await _fetchLiveBox(matchId);
      if(!el0) return;
      el0.innerHTML = d0
        ? ((_boxVir=()=>_bxFibaPbp(d0._fiba)), drawBoxScore(d0, c1, c2)) +
          '<div class="bff-note" style="border-top:none">Podatki so z uradnega sistema FIBA LiveStats, zajeti takoj po tekmi. '+
          'Ko KZS objavi zapisnik, jih zamenja uradna statistika.</div>'
        : '<div class="empty">Statistika še ni na voljo.</div>';
      return;
    }
    // Kvota posrednika je 100.000 zahtevkov na dan. Zavihek, pozabljen v
    // ozadju, bi brez tega porabil 5 zahtevkov na minuto celo noc — vec kot
    // vsi pravi gledalci skupaj. Ko se uporabnik vrne, osvezimo takoj
    // (poslusalec na visibilitychange spodaj).
    if(document.hidden) return;
    // Tekme je konec: izrisi se zadnjic in ugasni.
    const ls = (typeof liveScores!=='undefined' && liveScores[matchId]) || null;
    const konec = ls && ls.ended;
    const el = document.getElementById('mo-box-inner');
    if(!el) return;
    const d = await _fetchLiveBox(matchId);
    if(!d){
      if(!el.dataset.filled) el.innerHTML='<div class="empty">Boxscore med tekmo še ni na voljo — spodaj je uradni FIBA prikaz.</div>';
      return;
    }
    _boxVir = ()=>_bxFibaPbp(d._fiba);
    el.innerHTML = drawBoxScore(d, c1, c2);
    el.dataset.filled = '1';
    // Isti zajem nosi tudi cetrtine in tekoci rezultat, zato osvezimo se potek.
    try{ if(d && d._fiba) renderMatchFactsLive(matchId, c1, c2, d._fiba); }catch(e){}
    if(konec && liveBoxTimer){ clearInterval(liveBoxTimer); liveBoxTimer=null; }
  };
  await paint();
  if(enkrat) return;                          // koncana tekma — brez osvezevanja
  liveBoxTimer = setInterval(paint, 30000);   // tekma se spreminja počasi
  // Ob vrnitvi na zavihek osvezimo takoj, da uporabnik ne caka do 30 s.
  if(!window._liveVisHook){
    window._liveVisHook = true;
    document.addEventListener('visibilitychange',()=>{ if(!document.hidden && liveBoxTimer) paint(); });
  }
}

// Odpre profil igralca po stabilnem pid. Med živo tekmo igralca, ki nastopa
// prvič, v P še ni — sezonska statistika nastane šele iz končanih tekem —
// zato takrat namesto praznega profila povemo, zakaj ga še ni.
function openPlayerByPid(pid){
  pid = parseInt(pid,10);
  if(!pid) return;
  const idx = (typeof P!=='undefined' && P) ? P.findIndex(x=>x[F.pid]===pid) : -1;
  if(idx >= 0){ showPlayer(idx); return; }
  try{ toast('Profil bo na voljo, ko bo tekma obdelana','⏳'); }catch(e){}
}

// Met v boxscoreu: zadeti/vrženi in pod njima odstotek. Doslej je bil viden
// samo odstotek — "50 %" iz dveh metov in iz dvanajstih je bilo videti enako.
function _boxShot(m,a){
  if(!a) return '<td style="color:var(--mut)">—</td>';
  return `<td><span style="font-weight:600">${m}/${a}</span><br>`+
         `<span style="font-size:.6875rem;color:var(--mut)">${Math.round(m/a*100)}%</span></td>`;
}

// ═══ BOXSCORE: en igralec po četrtinah ═══
// Iz play-by-playa preštejemo igralčeve akcije po periodah. Preverjeno na 638
// igralcih 1. in 2. SKL: točke se z boxscorom ujemajo v vseh primerih, ostale
// statistike v 99,7 % (redka razlika je popravek v uradnem zapisniku — ta je
// v okvirju posebej označena). Igralca iščemo po POLNEM imenu in ekipi: Krka
// ima npr. dva Smitha in sam priimek ju pomeša.
// Minute: iz zacetne peterke (dogodek "starter") in menjav. Preverjeno na
// tekmi Sencur-Polzela: vseh 24 igralcev na 2 s natancno z minutami FIBA.
// Osebne napake: vsi dogodki "foul" (osebne + napadalne) = uradne osebne.
// Starejsi shranjeni PBP menjav nima — takrat vrstici minut in napak izpustimo.
var _boxVir = null;      // funkcija, ki vrne PBP (tabelo dogodkov) ali null; null = liga brez PBP
var _boxIzbran = null;   // {ti, k} — en igralec naenkrat, ostane izbran ob osvezitvi zive tekme
var _boxEkipe = null;    // zadnji izrisani ekipi (za primerjavo z uradnim zapisnikom)
function _bxNorm(x){return String(x||'').normalize('NFKD').replace(/[̀-ͯ]/g,'').toLowerCase().replace(/-/g,' ').replace(/\s+/g,' ').trim();}
function _bxKljuc(fn,ln){return _bxNorm(fn)+'|'+_bxNorm(ln);}
const _BX_VRSTE=[
  ['min','Minute'],['toc','Točke'],['2','2T (z/v)'],['3','3T (z/v)'],['pm','PM (z/v)'],
  ['nap','Napadalni skoki'],['obr','Obrambni skoki'],['pod','Podaje'],
  ['sto','Ukradene žoge'],['izg','Izgube'],['blk','Blokade'],['pz','Osebne napake']
];
// FIBA podatki zive tekme: dodamo zacetno peterko kot dogodke "starter" (na
// konec — seznam je od najnovejsega naprej) in trenutno uro za minute igralcev,
// ki so ta hip na igriscu.
function _bxFibaPbp(f){
  if(!f||!f.pbp) return null;
  const ev=_bxNormPeriode(f.pbp).slice();
  ['1','2'].forEach(t=>Object.values(((f.tm||{})[t]||{}).pl||{}).forEach(p=>{
    if(p.starter) ev.push({actionType:'starter',tno:+t,period:1,gt:'10:00',firstName:p.firstName,familyName:p.familyName});
  }));
  const [m,sk]=String(f.clock||'0:00').split(':');
  ev._ura={period:(f.periodType==='OVERTIME'?4:0)+(+f.period||0), sek:(+m||0)*60+(+sk||0)};
  return ev;
}
function _bxSek(gt){const [m,s]=String(gt||'0:00').split(':');return (+m||0)*60+(parseFloat(s)||0);}
function _bxMinFmt(sek){sek=Math.round(sek);return `${Math.floor(sek/60)}:${String(sek%60).padStart(2,'0')}`;}
function _boxPoCetrtinah(pbp, ti, k){
  const maxP=Math.max(4,...pbp.map(e=>+e.period||0));
  const per=Array.from({length:maxP},(_,i)=>i+1);
  const st={}; ['toc','2m','2a','3m','3a','pmm','pma','nap','obr','pod','sto','izg','blk','pz','min'].forEach(x=>st[x]=per.map(()=>0));
  // Minute: sprehod v kronoloskem redu (seznam je od najnovejsega naprej).
  const imaMenjave=pbp.some(e=>e.actionType==='starter');
  if(imaMenjave){
    const dolz=p=>p<=4?600:300;
    const moj=e=>+e.tno===ti+1 && _bxKljuc(e.firstName,e.familyName)===k;
    let na=false, vstop=0, cur=1;
    [...pbp].reverse().forEach(e=>{
      const p=+e.period||1;
      if(p!==cur){ if(na) st.min[cur-1]+=vstop; vstop=dolz(p); cur=p; }
      if(!moj(e)) return;
      if(e.actionType==='starter'){ na=true; vstop=600; }
      else if(e.actionType==='substitution'){
        const g=_bxSek(e.gt);
        if(e.subType==='out'&&na){ st.min[p-1]+=vstop-g; na=false; }
        // FIBA ima ponekod podvojen vstop; drugega prezremo, sicer bi
        // ponastavili cas vstopa in izgubili minute (preverjeno: Malovcic)
        else if(e.subType==='in'&&!na){ na=true; vstop=g; }
      }
    });
    if(na){
      // Ziva tekma: igralec je ta hip na igriscu — do trenutne ure, ne do konca periode.
      const u=pbp._ura, konec=(u&&u.period===cur)?u.sek:0;
      st.min[cur-1]+=Math.max(0,vstop-konec);
    }
  }
  pbp.forEach(e=>{
    if(+e.tno!==ti+1 || _bxKljuc(e.firstName,e.familyName)!==k) return;
    const i=(+e.period||0)-1; if(i<0||i>=maxP) return;
    const ok=+e.success===1, a=e.actionType;
    if(a==='2pt'){st['2a'][i]++; if(ok){st['2m'][i]++; st.toc[i]+=2;}}
    else if(a==='3pt'){st['3a'][i]++; if(ok){st['3m'][i]++; st.toc[i]+=3;}}
    else if(a==='freethrow'){st.pma[i]++; if(ok){st.pmm[i]++; st.toc[i]+=1;}}
    else if(a==='rebound') st[e.subType==='offensive'?'nap':'obr'][i]++;
    else if(a==='assist') st.pod[i]++;
    else if(a==='steal') st.sto[i]++;
    else if(a==='turnover') st.izg[i]++;
    else if(a==='block') st.blk[i]++;
    else if(a==='foul') st.pz[i]++;
  });
  return {per, st, imaMenjave};
}
function _boxCetrtineHtml(ti, ps){
  if(!_boxVir) return '';
  const pbp=_boxVir();
  const ime=`${(ps.matchTeamPlayerFirstname||'').trim()} ${ps.matchTeamPlayerLastname||''}`;
  // Zapiranje je spodaj: desno zgoraj je pritrjen gumb za zapiranje celega
  // okna tekme in bi se prekrivala.
  const glava=`<div class="bxq-h"><span><b>${ime}</b> po četrtinah</span></div>`;
  const zapri=`<button class="bxq-x" onclick="boxIzberi(null)">Zapri</button>`;
  if(!pbp||!pbp.length){
    return glava+'<div class="bxq-prazno">Nalagam play-by-play …</div>'+zapri;
  }
  const {per,st,imaMenjave}=_boxPoCetrtinah(pbp, ti, _bxKljuc(ps.matchTeamPlayerFirstname, ps.matchTeamPlayerLastname));
  const vsota=a=>a.reduce((x,y)=>x+y,0);
  const lbl=p=>p<=4?'Q'+p:(per.length===5?'POD':'P'+(p-4));
  const celica=(v,dim)=>`<td${dim?' class="bxq-0"':''}>${v}</td>`;
  const vrsta=(kl,ime)=>{
    let cells, tot;
    if(kl==='min'){
      cells=st.min.map(v=>celica(v?_bxMinFmt(v):'—',!v)).join('');
      tot=_bxMinFmt(vsota(st.min));
    } else if(kl==='2'||kl==='3'||kl==='pm'){
      const m=st[kl==='pm'?'pmm':kl+'m'], a=st[kl==='pm'?'pma':kl+'a'];
      cells=per.map((_,i)=>celica(a[i]?`${m[i]}/${a[i]}`:'—',!a[i])).join('');
      tot=`${vsota(m)}/${vsota(a)}`;
    } else {
      cells=st[kl].map(v=>celica(v,!v)).join(''); tot=vsota(st[kl]);
    }
    return `<tr><td class="bxq-l">${ime}</td>${cells}<td class="bxq-t">${tot}</td></tr>`;
  };
  // Primerjava z uradnim zapisnikom: kjer se sestevek ne ujema, povemo.
  const uradno={...(imaMenjave?{pz:ps.foulCommited}:{}),toc:ps.points,'2m':ps.twoPM,'2a':ps.twoPA,'3m':ps.threePM,'3a':ps.threePA,pmm:ps.fTM,pma:ps.fTA,
    nap:ps.offensiveRebounds,obr:ps.defensiveRebounds,pod:ps.assists,sto:ps.steals,izg:ps.turnovers,blk:ps.blocksInFavor};
  const IME={pz:'osebne napake',toc:'točke','2m':'zadeti met za 2','2a':'met za 2',"3m":'zadeti met za 3','3a':'met za 3',pmm:'zadeti prosti meti',pma:'prosti meti',nap:'napadalni skoki',obr:'obrambni skoki',pod:'podaje',sto:'ukradene žoge',izg:'izgube',blk:'blokade'};
  const razlike=Object.keys(uradno).filter(x=>uradno[x]!=null&&vsota(st[x])!==(uradno[x]||0)).map(x=>`${IME[x]} ${uradno[x]} (play-by-play ${vsota(st[x])})`);
  const opomba=razlike.length?`<div class="bxq-op">Uradni zapisnik se razlikuje: ${razlike.join(', ')}. Četrtine so iz play-by-playa.</div>`:'';
  return glava+`<div style="overflow-x:auto"><table class="bxq-t-tab"><thead><tr><th></th>${per.map(p=>`<th>${lbl(p)}</th>`).join('')}<th>Skupaj</th></tr></thead><tbody>`
    +_BX_VRSTE.filter(([k])=>imaMenjave||(k!=='min'&&k!=='pz')).map(([k,i])=>vrsta(k,i)).join('')+`</tbody></table></div>`+opomba+zapri;
}
// Izbira igralca. Prejsnji se odznaci (en igralec naenkrat).
function boxIzberi(cb){
  const vsi=document.querySelectorAll('.bx-cb');
  if(!cb||!cb.checked){ _boxIzbran=null; vsi.forEach(x=>x.checked=false); document.querySelectorAll('.bxq').forEach(x=>{x.innerHTML='';x.classList.remove('on');}); return; }
  vsi.forEach(x=>{ if(x!==cb) x.checked=false; });
  const ti=+cb.dataset.ti, k=decodeURIComponent(cb.dataset.k);
  _boxIzbran={ti,k};
  _boxNarisi();
  // PBP koncane tekme se nalozi sele na zahtevo — ko pride, izris ponovimo.
  if(_boxVir && !_boxVir()){
    if(typeof pbpLoaded!=='undefined' && !pbpLoaded && typeof loadPBPData==='function'){ try{loadPBPData();}catch(e){} }
    let n=0; const t=setInterval(()=>{ n++; if(!_boxIzbran||n>40){clearInterval(t);return;} if(_boxVir&&_boxVir()){clearInterval(t);_boxNarisi();} },500);
  }
}
function _boxNarisi(){
  document.querySelectorAll('.bxq').forEach(x=>{x.innerHTML='';x.classList.remove('on');});
  if(!_boxIzbran||!_boxEkipe) return;
  const {ti,k}=_boxIzbran;
  const ps=(_boxEkipe[ti].playerStats||[]).find(p=>_bxKljuc(p.matchTeamPlayerFirstname,p.matchTeamPlayerLastname)===k);
  const el=document.getElementById('bxq-'+ti);
  if(!ps||!el) return;
  el.innerHTML=_boxCetrtineHtml(ti, ps); el.classList.add('on');
}

// ═══ BOXSCORE: cela tabela za eno cetrtino ═══
// Izberes Q1-Q4 (ali podaljsek) in vsa tabela — igralci in vsota ekipe s
// procenti meta — pokaze samo to cetrtino. Vir je isti play-by-play kot pri
// okvirju za posameznega igralca (_boxPoCetrtinah). EFE za cetrtino je klasicna
// ucinkovitost: TOC + SK + POD + STO + BLK - zgreseni meti - zgreseni PM - IZG.
var _boxCetrt = 0;       // 0 = cela tekma
var _boxZadnji = null;   // zadnji argumenti izrisa (za ponovni izris ob izbiri)
function _boxCetrtinaPodatki(matchData, pbp, q){
  const i=q-1;
  const ekipa=(team,ti)=>{
    const ps=(team.playerStats||[]).map(p=>{
      const {st,imaMenjave}=_boxPoCetrtinah(pbp, ti, _bxKljuc(p.matchTeamPlayerFirstname,p.matchTeamPlayerLastname));
      const g=k=>st[k][i]||0;
      const fgm=g('2m')+g('3m'), fga=g('2a')+g('3a');
      const sk=g('nap')+g('obr');
      const kaj=fga||g('pma')||sk||g('pod')||g('sto')||g('izg')||g('blk')||g('pz');
      const eff=g('toc')+sk+g('pod')+g('sto')+g('blk')-(fga-fgm)-(g('pma')-g('pmm'))-g('izg');
      return Object.assign({},p,{
        played: !!(p.played && (g('min')>0 || kaj)),
        startingLineup:false,
        minutes: imaMenjave ? g('min')/60 : 0,
        points:g('toc'), twoPM:g('2m'), twoPA:g('2a'), threePM:g('3m'), threePA:g('3a'),
        fgM:fgm, fgA:fga, fTM:g('pmm'), fTA:g('pma'),
        offensiveRebounds:g('nap'), defensiveRebounds:g('obr'), totalRebounds:sk,
        assists:g('pod'), steals:g('sto'), turnovers:g('izg'), blocksInFavor:g('blk'),
        foulCommited: imaMenjave ? g('pz') : 0,
        efficiencyCustom:eff, efficiency:eff
      });
    });
    return Object.assign({},team,{playerStats:ps});
  };
  return Object.assign({},matchData,{firstTeam:ekipa(matchData.firstTeam,0), secondTeam:ekipa(matchData.secondTeam,1)});
}
function boxCetrtina(q){ _boxCetrt=q; _boxPrerisi(); }
function _boxPrerisi(){
  const el=document.getElementById('box-ovoj'); if(!el||!_boxZadnji) return;
  const t=document.createElement('div');
  t.innerHTML=drawBoxScore(_boxZadnji.matchData,_boxZadnji.c1,_boxZadnji.c2);
  if(t.firstElementChild) el.replaceWith(t.firstElementChild);
}

function drawBoxScore(matchData,c1,c2){
  _boxZadnji={matchData,c1,c2};
  _boxEkipe=[matchData.firstTeam,matchData.secondTeam];   // okvir igralca primerja s celo tekmo
  // Izbira cetrtine (le kjer je play-by-play)
  let izbira='', nalagam=false;
  if(_boxVir){
    const pbp=_boxVir();
    const maxP=pbp&&pbp.length?Math.max(4,...pbp.map(e=>+e.period||0)):4;
    if(_boxCetrt>maxP) _boxCetrt=0;
    const lbl=p=>p<=4?`Q${p}`:(maxP===5?'POD':`P${p-4}`);
    izbira=`<div class="box-cetrt" role="group" aria-label="Četrtina">`
      +[0,...Array.from({length:maxP},(_,k)=>k+1)].map(q=>`<button class="${_boxCetrt===q?'active':''}" onclick="boxCetrtina(${q})">${q?lbl(q):'Tekma'}</button>`).join('')
      +`</div>`;
    if(_boxCetrt){
      if(pbp&&pbp.length) matchData=_boxCetrtinaPodatki(matchData,pbp,_boxCetrt);
      else{
        nalagam=true;
        if(typeof pbpLoaded!=='undefined'&&!pbpLoaded&&typeof loadPBPData==='function'){ try{loadPBPData();}catch(e){} }
        let n=0; const t=setInterval(()=>{ n++; if(!_boxCetrt||n>40){clearInterval(t);return;} if(_boxVir&&_boxVir()){clearInterval(t);_boxPrerisi();} },500);
      }
    }
  }
  if(nalagam) return `<div id="box-ovoj">${izbira}<div class="empty">Nalagam play-by-play …</div></div>`;
  const teams=[matchData.firstTeam,matchData.secondTeam];
  const colors=[c1,c2];
  const vsi=teams.flatMap(t=>(t.playerStats||[]));
  const kje=(f)=>vsi.some(p=>(p[f]||0)>0);

  // KZS za 3. SKL vodi skrajsan zapisnik: tocke, zadete mete (BREZ poskusov),
  // proste mete s poskusi in osebne napake — minut, skokov in asistenc ni.
  // Prej je izris filtriral igralce po "minutes>0", zato je pri 3. SKL odpadel
  // cisto vsak in ostala je prazna tabela s samo vrstico Skupaj. Zdaj stolpce
  // izpeljemo iz tega, kar tekma dejansko ima — isti izris tako sluzi polnemu
  // in skrajsanemu zapisniku, brez posebnega pravila za ligo.
  const ima = {
    min:  kje('minutes'),
    sk:   vsi.some(p=>((p.offensiveRebounds||0)+(p.defensiveRebounds||0))>0),
    ast:  kje('assists'),
    dva:  kje('twoPA')   || kje('twoPM'),
    tri:  kje('threePA') || kje('threePM'),
    pm:   kje('fTA')     || kje('fTM'),
    stoizg: kje('steals') || kje('turnovers'),
    pz:   kje('foulCommited'),
    efe:  vsi.some(p=>(p.efficiencyCustom||p.efficiency||0)!==0),
  };
  // Ce poskusov ni zabelezenih, je "7/0" in "—%" nesmisel: pokazemo le zadete.
  const samoZadeti = {dva:!kje('twoPA'), tri:!kje('threePA'), pm:!kje('fTA')};

  const celicaMet=(m,a,leZadeti)=>{
    if(leZadeti) return `<td>${m||0}</td>`;
    return _boxShot(m,a);
  };

  const sections=teams.map((team,ti)=>{
    const played=(team.playerStats||[])
      .filter(ps=>ps.played)
      .sort((a,b)=>b.points-a.points);
    const rows=played.map(ps=>{
      const nm=`${(ps.matchTeamPlayerFirstname||'').trim()} ${ps.matchTeamPlayerLastname||''}`;
      return `<tr>
      <td style="font-weight:500">${_boxVir?(()=>{const k=_bxKljuc(ps.matchTeamPlayerFirstname,ps.matchTeamPlayerLastname);const on=_boxIzbran&&_boxIzbran.ti===ti&&_boxIzbran.k===k;return `<input type="checkbox" class="bx-cb" data-ti="${ti}" data-k="${encodeURIComponent(k)}" ${on?'checked':''} onchange="boxIzberi(this)" title="Pokaži po četrtinah" aria-label="${nm} po četrtinah">`;})():''}<span class="box-player" onclick="openPlayerByPid(${ps.playerId||0})">${nm}</span> <span style="font-size:.6875rem;color:var(--mut)">${ps.startingLineup?'●':''}</span></td>
      ${ima.min?`<td>${fmt(ps.minutes,0)}'</td>`:''}
      <td class="box-toc">${ps.points}</td>
      ${ima.sk?`<td>${(ps.offensiveRebounds||0)+(ps.defensiveRebounds||0)}</td>`:''}
      ${ima.ast?`<td>${ps.assists||0}</td>`:''}
      ${ima.dva?celicaMet(ps.twoPM,ps.twoPA,samoZadeti.dva):''}
      ${ima.tri?celicaMet(ps.threePM,ps.threePA,samoZadeti.tri):''}
      ${ima.pm?celicaMet(ps.fTM,ps.fTA,samoZadeti.pm):''}
      ${ima.stoizg?`<td>${ps.steals||0}/${ps.turnovers||0}</td>`:''}
      ${ima.pz?`<td>${ps.foulCommited||0}</td>`:''}
      ${ima.efe?`<td style="${(ps.efficiencyCustom||ps.efficiency||0)<0?'color:var(--mut)':''}">${ps.efficiencyCustom||ps.efficiency||0}</td>`:''}
    </tr>`;}).join('');

    const sum=(f)=>played.reduce((s,p)=>s+(p[f]||0),0);
    const tot=`<tr class="box-total">
      <td style="font-weight:700">Skupaj</td>
      ${ima.min?'<td></td>':''}
      <td class="box-toc">${sum('points')}</td>
      ${ima.sk?`<td>${sum('offensiveRebounds')+sum('defensiveRebounds')}</td>`:''}
      ${ima.ast?`<td>${sum('assists')}</td>`:''}
      ${ima.dva?celicaMet(sum('twoPM'),sum('twoPA'),samoZadeti.dva):''}
      ${ima.tri?celicaMet(sum('threePM'),sum('threePA'),samoZadeti.tri):''}
      ${ima.pm?celicaMet(sum('fTM'),sum('fTA'),samoZadeti.pm):''}
      ${ima.stoizg?`<td>${sum('steals')}/${sum('turnovers')}</td>`:''}
      ${ima.pz?`<td>${sum('foulCommited')}</td>`:''}
      ${ima.efe?'<td></td>':''}
    </tr>`;

    const glava = `<th style="text-align:left;padding-left:8px;min-width:140px">IGRALEC</th>`
      + (ima.min?'<th>MIN</th>':'') + '<th>TOČ</th>'
      + (ima.sk?'<th>SK</th>':'') + (ima.ast?'<th>AST</th>':'')
      + (ima.dva?'<th>2T</th>':'') + (ima.tri?'<th>3T</th>':'') + (ima.pm?'<th>PM</th>':'')
      + (ima.stoizg?'<th>STO/IZG</th>':'') + (ima.pz?'<th>PŽ</th>':'')
      + (ima.efe?'<th>EFE</th>':'');

    return `<div style="margin-bottom:16px">
      <div class="mo-section-title" style="color:${colors[ti]}">${team.teamName}</div>
      ${_boxVir?`<div class="bxq${_boxIzbran&&_boxIzbran.ti===ti?' on':''}" id="bxq-${ti}">${(()=>{if(!_boxIzbran||_boxIzbran.ti!==ti)return '';const ps=((_boxEkipe[ti]||team).playerStats||[]).find(p=>_bxKljuc(p.matchTeamPlayerFirstname,p.matchTeamPlayerLastname)===_boxIzbran.k);return ps?_boxCetrtineHtml(ti,ps):'';})()}</div>`:''}
      <div style="overflow-x:auto"><table class="st" style="font-size:.72rem">
        <thead><tr>${glava}</tr></thead>
        <tbody>${rows}${tot}</tbody>
      </table></div>
    </div>`;
  }).join('');

  // Pri skrajsanem zapisniku povejmo, zakaj stolpcev ni — sicer je videti,
  // kot da podatki manjkajo po nasi krivdi.
  const opomba = (!ima.min && !ima.sk && !ima.ast)
    ? `<div class="bff-note" style="border-top:none;padding-top:0">V tej ligi se v zapisnik vnašajo le točke, zadeti meti, prosti meti in osebne napake — minut, skokov in asistenc KZS ne beleži.</div>`
    : '';
  const opCetrt = _boxCetrt
    ? `<div class="bff-note" style="border-top:none;padding-top:0">Statistika ${_boxCetrt<=4?_boxCetrt+'. četrtine':'podaljška'} iz play-by-playa. EFE je klasična učinkovitost (točke + skoki + podaje + ukradene + blokade − zgrešeni meti − izgube).</div>`
    : '';
  return `<div id="box-ovoj">${izbira}${sections}${opomba}${opCetrt}</div>`;
}

// ═══════════════════════════════════════════════════
// LEAGUE LEADERS
// ═══════════════════════════════════════════════════
const LEADER_CATS=[
  {lbl:'Točke',icon:'🏀',color:'var(--acc)',k:'toc',fi:F.toc,div:true},
  {lbl:'Skoki',icon:'💪',color:'var(--blue)',k:'sk',calc:p=>p[F.nap]+p[F.obr],div:true},
  {lbl:'Asistence',icon:'🎯',color:'var(--purple)',k:'pod',fi:F.pod,div:true},
  {lbl:'Efektivnost',icon:'⚡',color:'var(--green)',k:'efe',fi:F.efe,div:true},
  {lbl:'Blokade',icon:'🛡️',color:'#818cf8',k:'blk',fi:F.blk,div:true},
  {lbl:'2T %',icon:'🎯',color:'#f59e0b',k:'fg2pct',pct:true,m:p=>p[F.fg2m],a:p=>p[F.fg2a],minKey:'min2T'},
  {lbl:'3T %',icon:'🌟',color:'#06b6d4',k:'fg3pct',pct:true,m:p=>p[F.fg3m],a:p=>p[F.fg3a],minKey:'min3T'},
  {lbl:'PM %',icon:'🎰',color:'#34d399',k:'fgpct',pct:true,m:p=>p[F.ftm],a:p=>p[F.fta],minKey:'minPM'},
  {lbl:'STO',icon:'🕵️',color:'#f87171',k:'sto',fi:F.sto,div:true},
  {lbl:'True Shooting %',icon:'🎯',color:'#a78bfa',k:'ts',ts:true},
  {lbl:'Assist / Turnover',icon:'⚖️',color:'#fb923c',k:'at',at:true},
  {lbl:'Usage Rate',icon:'🔄',color:'#38bdf8',k:'usg',usg:true},
  {lbl:'PER',icon:'⭐',color:'#fbbf24',k:'per',per:true},
  {lbl:'Točke v raketi',icon:'🏟️',color:'#c084fc',k:'pip',fi:F.pip,div:true},
  {lbl:'Fast Break',icon:'⚡',color:'#fb7185',k:'fb',fi:F.fb,div:true},
];

// ═══════════════════════════════════════════════════
// SHAREABLE PLAYER CARDS (canvas → PNG for social)
// ═══════════════════════════════════════════════════
let _shareName='kartica';
// ═══════════════════════════════════════════════════
// 2K KARTICE — overall iz bElo, atributi iz statistike
// ═══════════════════════════════════════════════════
// bElo → 2K skala (0-99). bElo ~1500 = povprečje ligaš ≈ 75.
// Ekipe izločene iz Power rankinga in 2K kartic.
// Cedevita Olimpija (prvak) igra le končnico 1.SKL — vzorec je premajhen
// in nereprezentativen (njihov pravi nivo je Eurocup/ABA). NE velja za
// "Cedevita Olimpija mladi", ki je redna ekipa 3. lige.
function _isExcludedTeam(name){
  const n=normalizeTeamName(name||'');
  return n==='Cedevita Olimpija';
}
// ═══ OVR za 2K kartico ═══
// Prej: OVR = preslikava bElo. bElo po treh kolih komaj zapusti 1500 (razpon vseh
// igralcev 71-81, korelacija z Game Score 0,58), ob porazu pa nosilca kaznuje
// bolj kot rezervista — Zuher (7 min, 4 tocke) je imel 75, Orel (31 min, 16
// tock) 73. Zdaj OVR iz igre same:
//   kakovost q = 0,60 x percentil(Game Score/tekmo) + 0,25 x percentil(GS na 36 min)
//              + 0,15 x percentil(minute/tekmo)          (3. SKL: le GS/tekmo)
//   letos z lansko sezono (ista liga, vsaj 5 tekem):  q = (G*q_letos + 4*q_lani) / (G + 4)
//   brez lanske:                                      q = (G*q_letos + 2*0,5)   / (G + 2)
//     -> lanska igra steje toliko kot 4 letosnje tekme in z vsako tekmo manj;
//        novinec se na zacetku pomakne proti sredini, ker o njem vemo malo.
//   OVR = spodaj + (zgoraj - spodaj) x q^1,3   v razponu lige (1. SKL 58-95 ...)
// Lanske ocene: data/ovr_prior.json (scripts/ovr_prior.py, ista formula).
const OVR_RAZPON={liga1:[58,95],liga2:[52,84],liga3:[45,72]};
var _ovrPrior=null, _ovrPriorObljuba=null, _ovrKak=null;
function naloziOvrPrior(){
  if(_ovrPrior) return Promise.resolve(_ovrPrior);
  if(!_ovrPriorObljuba) _ovrPriorObljuba=fetch(GITHUB_RAW+'/ovr_prior.json')
    .then(r=>r.ok?r.json():null).catch(()=>null)
    .then(d=>(_ovrPrior=d||{lige:{}}));
  return _ovrPriorObljuba;
}
function _ovrPercentil(vals){
  const s=[...vals].sort((a,b)=>a-b), n=s.length, m=new Map();
  s.forEach(v=>{ if(m.has(v))return; let manj=0,enako=0; for(const x of s){ if(x<v)manj++; else if(x===v)enako++; } m.set(v,(manj+(enako-1)/2)/Math.max(n-1,1)); });
  return v=>m.get(v);
}
function _ovrKakovost(){
  const LP=getLeaguePlayers();
  if(_ovrKak&&_ovrKak.LP===LP) return _ovrKak.q;
  const igr=LP.filter(p=>p[F.T]>0);
  const gs=p=>gameScore({pts:p[F.toc],fgm:p[F.fg2m]+p[F.fg3m],fga:p[F.fg2a]+p[F.fg3a],ftm:p[F.ftm],fta:p[F.fta],
    orb:p[F.nap],drb:p[F.obr],stl:p[F.sto],ast:p[F.pod],blk:p[F.blk],pf:p[F.pz],tov:p[F.izg]});
  const gsPG=new Map(igr.map(p=>[p,gs(p)/p[F.T]]));
  const pGs=_ovrPercentil([...gsPG.values()]);
  const q=new Map();
  if(leagueHasFullStats()){
    const minPG=new Map(igr.map(p=>[p,p[F.MIN]/p[F.T]]));
    const g36=new Map(igr.filter(p=>p[F.MIN]>=40).map(p=>[p,gs(p)/p[F.MIN]*36]));
    const pMin=_ovrPercentil([...minPG.values()]), p36=_ovrPercentil([...g36.values()]);
    igr.forEach(p=>{
      const uc=g36.has(p)?p36(g36.get(p)):pGs(gsPG.get(p));
      q.set(p[F.pid], 0.60*pGs(gsPG.get(p)) + 0.25*uc + 0.15*pMin(minPG.get(p)));
    });
  } else igr.forEach(p=>q.set(p[F.pid], pGs(gsPG.get(p))));
  _ovrKak={LP,q};
  return q;
}
function izracunajOVR(p){
  const qLetos=_ovrKakovost().get(p[F.pid]);
  if(qLetos==null) return null;
  const G=p[F.T];
  const lani=(_ovrPrior&&_ovrPrior.sezona===_currentSeason-1)?(((_ovrPrior.lige||{})[currentLeague]||{})[p[F.pid]]||null):null;
  const imaLani=lani&&lani.t>=5;
  const k=imaLani?4:2, qp=imaLani?lani.q:0.5;
  const q=(G*qLetos+k*qp)/(G+k);
  const [lo,hi]=OVR_RAZPON[currentLeague]||OVR_RAZPON.liga1;
  return {ovr:Math.round(lo+(hi-lo)*Math.pow(q,1.3)), q, qLetos, qLani:imaLani?lani.q:null, utezLetos:G/(G+k), k};
}

function bEloToOvr(be){
  if(be==null)return null;
  const cfg=LEAGUE_OVR_CFG[currentLeague]||LEAGUE_OVR_CFG.liga1;
  // Sidro = povprečen igralec lige. Spread = bElo na 1 OVR (nižja liga = bolj strnjeno).
  const ovr=Math.round(cfg.anchor+(be-1500)/cfg.spread);
  return Math.max(40,Math.min(99,ovr));
}
// Percentil igralčeve vrednosti proti ligi (0..1)
// Prag tekem za primerjalno skupino lige. Fiksni prag (10 oz. 5 tekem) na
// zacetku sezone nikogar ne zajame: po 3 kolih je skupina prazna in primerjava
// se sesuje — radar je imel lestvico 0,1 (vsak igralec "najboljsi v ligi",
// negativna EFE je odletela cez graf, povprecje 0/0), atributi pa so vsem
// igralcem dali isti 50. percentil. Prag zato sledi sezoni: polovica najvec
// odigranih tekem, najmanj 1, najvec polni prag.
function pragTekem(polni){
  const maxT=Math.max(0,...getLeaguePlayers().map(p=>p[F.T]||0));
  return Math.max(1, Math.min(polni, Math.ceil(maxT/2)));
}
function _pctlRank(value,allValues){
  if(value==null||!allValues.length)return 0.5;
  const valid=allValues.filter(v=>v!=null).sort((a,b)=>a-b);
  if(!valid.length)return 0.5;
  let below=0; valid.forEach(v=>{if(v<value)below++;});
  return below/valid.length;
}
// 6 atributov kot percentil v ligi (0..1; primerjalna skupina: igralci nad pragom tekem).
// Na lestvico kartice jih preslika atributiZaKartico — ista kot OVR.
function computePlayerAttributes(merged){
  const t=Math.max(merged[F.T],1);
  const pool=getLeaguePlayers().filter(p=>p[F.T]>=pragTekem(5));
  const per=(fn)=>pool.map(fn);
  const tt=p=>Math.max(p[F.T],1);

  // ── PER-GAME kakovost (kako dober na tekmo) ──
  // MET: strelska učinkovitost (TS%) + grožnja od trojke (volumen×natančnost).
  //   Tako strelec trojk (npr. 2.4 trojke/tekmo @ dober %) dobi zaslužen MET.
  const _shoot3=(m)=>{const tm=Math.max(m[F.T],1);const made3=m[F.fg3m]/tm;const att3=m[F.fg3a]/tm;const acc=att3>0?m[F.fg3m]/(att3*tm):(m[F.fg3a]>0?pct(m[F.fg3m],m[F.fg3a])/100:0);return made3*(0.5+acc);}; // zadete 3 × (osnova+natančnost)
  const qShoot =(tsOf(merged)||0)+_shoot3(merged)*4;   // 3T grožnja prispeva k MET
  // RAKETA (igra pod košem): točke v raketi + natančnost metov za 2. Ni cel napad —
  //   zunanji met je v MET. Skupaj sestavljata ofenzivni prispevek.
  const qInside=(merged[F.pip]/t)+(pct(merged[F.fg2m],merged[F.fg2a])||0)*0.15;
  const qPlay  =(merged[F.pod]/t)+(merged[F.izg]>0?merged[F.pod]/merged[F.izg]:merged[F.pod]/t);
  const qReb   =((merged[F.nap]+merged[F.obr])/t);
  // OBRAMBA: blokade so močnejši signal prave obrambe kot kraje (kraje = pogosto špekulacija).
  const qDef   =((merged[F.sto]*0.6+merged[F.blk]*1.4)/t);
  const qImpact=(merged[F.efe]/t);
  // ── SKUPNI doprinos (koliko je ekipi dal čez sezono) ──
  const sInside=merged[F.pip]+merged[F.fg2m]*0.5;
  const sPlay  =merged[F.pod];
  const sReb   =merged[F.nap]+merged[F.obr];
  const sDef   =merged[F.sto]*0.6+merged[F.blk]*1.4;
  const sImpact=merged[F.efe];
  const sShoot =merged[F.toc]+merged[F.fg3m]*1.5; // točke + bonus za zadete trojke

  // ligaške porazdelitve (kakovost) — iste formule kot zgoraj
  const dqShoot =per(p=>(tsOf(p)||0)+_shoot3(p)*4);
  const dqInside=per(p=>(p[F.pip]/tt(p))+(pct(p[F.fg2m],p[F.fg2a])||0)*0.15);
  const dqPlay  =per(p=>(p[F.pod]/tt(p))+(p[F.izg]>0?p[F.pod]/p[F.izg]:p[F.pod]/tt(p)));
  const dqReb   =per(p=>(p[F.nap]+p[F.obr])/tt(p));
  const dqDef   =per(p=>(p[F.sto]*0.6+p[F.blk]*1.4)/tt(p));
  const dqImpact=per(p=>p[F.efe]/tt(p));
  // ligaške porazdelitve (skupni doprinos)
  const dsShoot =per(p=>p[F.toc]+p[F.fg3m]*1.5);
  const dsInside=per(p=>p[F.pip]+p[F.fg2m]*0.5);
  const dsPlay  =per(p=>p[F.pod]);
  const dsReb   =per(p=>p[F.nap]+p[F.obr]);
  const dsDef   =per(p=>p[F.sto]*0.6+p[F.blk]*1.4);
  const dsImpact=per(p=>p[F.efe]);

  // Blend percentilov: kakovost W_Q + skupni doprinos W_S (0..1).
  // MET ima manjšo težo volumna (TS% je že razmerje), ostali polni blend.
  const blend=(qv,qd,sv,sd,wQ)=>{
    const pQ=_pctlRank(qv,qd), pS=_pctlRank(sv,sd);
    return wQ*pQ+(1-wQ)*pS;
  };
  const _attrs={
    met:    blend(qShoot, dqShoot, sShoot, dsShoot, 0.78),
    napad:  blend(qInside,dqInside,sInside,dsInside,0.65),
    podaja: blend(qPlay,  dqPlay,  sPlay,  dsPlay,  0.65),
    skok:   blend(qReb,   dqReb,   sReb,   dsReb,   0.65),
    obramba:blend(qDef,   dqDef,   sDef,   dsDef,   0.65),
    efekt:  blend(qImpact,dqImpact,sImpact,dsImpact,0.6)
  };
  return _attrs;
}
// ═══ Atributi na kartici — na isti lestvici kot OVR ═══
// Prej so bili atributi v vseh ligah na lestvici 45-92 in brez upoštevanja
// vzorca, OVR pa ima razpon lige (2. SKL 52-84) in z malo tekmami upošteva
// lansko igro oziroma sredino. Zato je imel Nosakhare (2. SKL, 3 tekme) OVR 72
// in štiri atribute med 88 in 91 — več od najboljšega OVR v ligi (81).
// Zdaj:
//   s = w x percentil atributa + (1 - w) x skupna kakovost q (ista kot za OVR)
//   w = G / (G + k/2)  — posamezna statistika (skoki, podaje) se ustali hitreje
//                        kot skupni vpliv, zato pol manj previdnosti kot pri OVR
//   vrednost = spodaj + (zgoraj - spodaj) x s^1,3  — ista preslikava kot OVR
// Povprečje atributov je tako v povprečju za manj kot 1 točko od OVR (preverjeno
// na 2. SKL: 124 igralcev), profil igralca (močne in šibke strani) pa ostane.
function atributiZaKartico(merged,o,perc){
  const G=Math.max(merged[F.T],1), k=o&&o.k!=null?o.k:2, q=o&&o.q!=null?o.q:0.5;
  const w=G/(G+k/2);
  const [lo,hi]=OVR_RAZPON[currentLeague]||OVR_RAZPON.liga1;
  const s={}, v={};
  Object.entries(perc).forEach(([ime,p])=>{
    s[ime]=w*p+(1-w)*q;
    v[ime]=Math.round(lo+(hi-lo)*Math.pow(s[ime],1.3));
  });
  // 🥚 Easter egg: Mark (52122) in Matic (52121) Hudobivnik — MET vedno 99.
  // Edini hard-code; OVR in ostali atributi ostanejo realni.
  if((merged[F.pid]===52122||merged[F.pid]===52121)&&v.met!=null){ v.met=99; s.met=1; }
  return {v,s};
}
// 3. SKL beleži le točke in mete (brez skokov, podaj, poskusov iz igre), zato
// so bili PODAJA, SKOK, OBRAMBA in EFEKT tam vsem enaki 45. Kartica v tej
// ligi pokaže samo, kar podatki res povedo. Vrne percentile (0..1) kot
// computePlayerAttributes.
function computePlayerAttributesOsnovni(merged){
  const pool=getLeaguePlayers().filter(p=>p[F.T]>=pragTekem(5));
  const tt=p=>Math.max(p[F.T],1);
  // prosti meti: natančnost x volumen (polna vrednost od dveh poskusov na tekmo)
  const pm=p=>p[F.fta]>0?(p[F.ftm]/p[F.fta])*Math.min(1,p[F.fta]/tt(p)/2):0;
  return {
    tocke: _pctlRank(merged[F.toc]/tt(merged), pool.map(p=>p[F.toc]/tt(p))),
    za3:   _pctlRank(merged[F.fg3m]/tt(merged), pool.map(p=>p[F.fg3m]/tt(p))),
    za2:   _pctlRank(merged[F.fg2m]/tt(merged), pool.map(p=>p[F.fg2m]/tt(p))),
    prosti:_pctlRank(pm(merged), pool.map(pm)),
  };
}
// Značke kot v 2K: stopnja pove, kako visoko je igralec v ligi pri tej
// lastnosti (s = isti, z vzorcem uravnoteženi delež kot za atribut). Prej je
// bila značka da/ne pri atributu 84 na lestvici 45-92, ne glede na ligo.
const ZNACKA_STOPNJE=[
  {od:.97,ime:'LEGENDA',c:'#c4b5fd'},
  {od:.92,ime:'ZLATO',c:'#f5c451'},
  {od:.86,ime:'SREBRO',c:'#d4d8e0'},
  {od:.78,ime:'BRON',c:'#d79a6c'},
];
function computeBadges(merged,s,o){
  const t=Math.max(merged[F.T],1);
  const pool=getLeaguePlayers().filter(p=>p[F.T]>=pragTekem(5));
  const polna=leagueHasFullStats();
  // točke na tekmo (v 3. SKL so že atribut)
  const toc=polna?atributiZaKartico(merged,o,{toc:_pctlRank(merged[F.toc]/t,pool.map(p=>p[F.toc]/Math.max(p[F.T],1)))}).s.toc:s.tocke;
  const kandidati=polna?[
    ['Ostrostrelec','tarca',s.met],
    ['Skakalec','skok',s.skok],
    ['Dirigent','podaja',s.podaja],
    ['Branilec','scit',s.obramba],
    ['Rušilec','strela',s.napad],
    ['Strelec','plamen',toc],
    ['Zvezda','zvezda',s.efekt],
  ]:[
    ['Ostrostrelec','tarca',s.za3],
    ['Rušilec','strela',s.za2],
    ['Strelec','plamen',toc],
    ['Mirna roka','merilnik',s.prosti],
  ];
  return kandidati
    .map(([l,ik,v])=>({l,ik,v,s:ZNACKA_STOPNJE.find(z=>v>=z.od)}))
    .filter(z=>z.s).sort((a,b)=>b.v-a.v).slice(0,4);
}

// ═══ KARTICE ZA DELJENJE — skupna orodja (2K, Peterka kola) ═══
const _KC={BG:'#0a0a0c',KARTA:'#111114',KART:'#141417',KART2:'#1b1b1f',TXT:'#f4f4f5',SUB:'#a1a1aa',MUT:'#8b8b94',
  FD:'"Barlow Condensed", sans-serif',FI:'"Inter", sans-serif'};
async function _kcPisave(){
  try{ await Promise.all(['700 64px "Barlow Condensed"','600 28px "Barlow Condensed"','500 28px "Inter"','600 28px "Inter"','700 28px "Inter"']
    .map(f=>document.fonts.load(f))); }catch(e){}
}
function _kcA(hex,a){
  let h=String(hex||'#888888').replace('#','');
  if(h.length===3)h=h.split('').map(c=>c+c).join('');
  const n=parseInt(h.slice(0,6),16);
  return `rgba(${(n>>16)&255},${(n>>8)&255},${n&255},${a})`;
}
function _kcRR(x,X,Y,w,h,r){
  x.beginPath();x.moveTo(X+r,Y);x.arcTo(X+w,Y,X+w,Y+h,r);x.arcTo(X+w,Y+h,X,Y+h,r);x.arcTo(X,Y+h,X,Y,r);x.arcTo(X,Y,X+w,Y,r);x.closePath();
}
function _kcRazmik(x,px){ if('letterSpacing' in x) x.letterSpacing=px+'px'; }
// Največja velikost pisave (od maxV navzdol do minV), pri kateri gre besedilo v širino.
function _kcVelikost(x,txt,maxW,maxV,minV,teza,druz){
  for(let v=maxV;v>minV;v-=2){ x.font=`${teza} ${v}px ${druz}`; if(x.measureText(txt).width<=maxW)return v; }
  x.font=`${teza} ${minV}px ${druz}`; return minV;
}
function _kcSkrajsaj(x,txt,maxW){
  if(x.measureText(txt).width<=maxW)return txt;
  while(txt.length>1&&x.measureText(txt+'…').width>maxW)txt=txt.slice(0,-1);
  return txt.trimEnd()+'…';
}
// Priimek v eni vrstici (pomanjšan do minV); če ne gre in je dovoljeno, v dveh
// vrsticah, razdeljen tam, kjer sta vrstici najbolj enako dolgi; sicer skrajšan.
function _kcPriimek(x,txt,maxW,maxV,minV,dve,druz){
  const v1=_kcVelikost(x,txt,maxW,maxV,minV,700,druz);
  if(x.measureText(txt).width<=maxW||!dve||!txt.includes(' '))
    return {vrstice:[_kcSkrajsaj(x,txt,maxW)],v:v1};
  const b=txt.split(' '); let naj=null;
  x.font=`700 ${maxV}px ${druz}`;
  for(let i=1;i<b.length;i++){
    if(b[i]==='-')continue;                     // vezaj ostane na koncu prve vrstice
    const a=b.slice(0,i).join(' '), c=b.slice(i).join(' ');
    const w=Math.max(x.measureText(a).width,x.measureText(c).width);
    if(!naj||w<naj.w)naj={a,c,w};
  }
  const v2=Math.min(_kcVelikost(x,naj.a,maxW,maxV,minV,700,druz),_kcVelikost(x,naj.c,maxW,maxV,minV,700,druz));
  x.font=`700 ${v2}px ${druz}`;
  return {vrstice:[_kcSkrajsaj(x,naj.a,maxW),_kcSkrajsaj(x,naj.c,maxW)],v:v2};
}
// Ime in priimek ločeno: priimek velik, ime nad njim manjše. KZS ju v sestavih
// vodi posebej (rosters.json, "last"); statistika ima le polno ime, zato je bil
// "Bright Ogbemudia Nosakhare" en sam dolg napis čez pol kartice.
let _kcPriimki=null;
function _kcIme(pid,polno){
  if(!_kcPriimki&&_ROSTERS){
    _kcPriimki=new Map();
    Object.values(_ROSTERS.leagues||{}).forEach(L=>(L.teams||[]).forEach(t=>t.players.forEach(p=>{ if(p.last)_kcPriimki.set(p.pid,p.last); })));
  }
  polno=String(polno||'').trim();
  let pr=_kcPriimki&&_kcPriimki.get(pid);
  if(!pr||!polno.endsWith(pr)){
    const m=polno.match(/(\S+\s+-\s+\S+|\S+)$/);   // "Gerželj - Čebron" je en priimek
    pr=m?m[1]:polno;
  }
  return {ime:polno.slice(0,polno.length-pr.length).trim(), priimek:pr};
}
// Fotografija, ki mehko zbledi v ozadje (maska prosojnosti v ločenem canvasu,
// zato pod njo ostane vse, kar je že narisano — sij, tekstura, barva kartice).
// vinjeta: temnejši robovi (množenje), da svetlo ozadje fotografij KZS
// (bela stena) ne izstopa kot svetel pravokotnik — igralec ostane osvetljen.
function _kcFoto(x,img,X,Y,w,h,{levo=0,desno=0,spodaj=0,vinjeta=0}={}){
  if(!img)return false;
  w=Math.round(w); h=Math.round(h);
  const c=document.createElement('canvas'); c.width=w; c.height=h;
  const o=c.getContext('2d'); o.imageSmoothingEnabled=true; o.imageSmoothingQuality='high';
  const iw=img.naturalWidth, ih=img.naturalHeight, s=Math.max(w/iw,h/ih), dw=iw*s, dh=ih*s;
  o.drawImage(img,(w-dw)/2,0,dw,dh);   // poravnano zgoraj: obraz ostane v kadru
  if(vinjeta){
    const cx=w*0.5, cy=h*0.4, g=o.createRadialGradient(cx,cy,Math.min(w,h)*0.2,cx,cy,Math.max(w,h)*0.75);
    const t=Math.round(255*(1-vinjeta));
    g.addColorStop(0,'#fff'); g.addColorStop(1,`rgb(${t},${t},${t+4})`);
    o.globalCompositeOperation='multiply'; o.fillStyle=g; o.fillRect(0,0,w,h);
  }
  o.globalCompositeOperation='destination-in';
  const maska=(x0,y0,x1,y1,obrni)=>{ const g=o.createLinearGradient(x0,y0,x1,y1);
    g.addColorStop(0,obrni?'rgba(0,0,0,0)':'#000'); g.addColorStop(1,obrni?'#000':'rgba(0,0,0,0)'); o.fillStyle=g; o.fillRect(0,0,w,h); };
  if(levo)maska(0,0,levo,0,true);
  if(desno)maska(w-desno,0,w,0,false);
  if(spodaj)maska(0,h-spodaj,0,h,false);
  x.drawImage(c,X,Y);
  return true;
}
// Ikone iz istega nabora kot na strani (SVG simboli #i-...), da je jezik enak.
const _KC_IKONE={scit:'M12 3.5l7 2.8v5.4c0 4.3-3 7.7-7 8.8-4-1.1-7-4.5-7-8.8V6.3z',
  plamen:'M12 3.5c.6 3.2 4.3 5 4.3 9.6a4.3 4.3 0 0 1-8.6 0c0-2 1-3.4 2.1-4.3.1 1.8 1 2.9 2.1 3.2-.7-3-.6-5.7.1-8.5z'};
function _kcIkona(x,ime,cx,cy,vel,barva,debelina){
  x.save(); x.translate(cx-vel/2,cy-vel/2); x.scale(vel/24,vel/24);
  x.strokeStyle=barva; x.fillStyle=barva; x.lineWidth=(debelina||2)*24/vel; x.lineCap='round'; x.lineJoin='round';
  if(_KC_IKONE[ime]){ x.stroke(new Path2D(_KC_IKONE[ime])); x.restore(); return; }
  const sym=document.getElementById('i-'+ime);
  [...(sym?sym.children:[])].forEach(el=>{
    let p=null; const t=el.tagName.toLowerCase();
    if(t==='path')p=new Path2D(el.getAttribute('d'));
    else if(t==='circle'){ p=new Path2D(); p.arc(+el.getAttribute('cx'),+el.getAttribute('cy'),+el.getAttribute('r'),0,Math.PI*2); }
    else if(t==='rect'){ p=new Path2D(); p.rect(+el.getAttribute('x'),+el.getAttribute('y'),+el.getAttribute('width'),+el.getAttribute('height')); }
    if(!p)return;
    if(el.getAttribute('fill')==='currentColor')x.fill(p); else x.stroke(p);
  });
  x.restore();
}
function _kcSesterokotnik(x,cx,cy,r){
  x.beginPath();
  for(let i=0;i<6;i++){ const a=Math.PI/180*(60*i-90); const px=cx+r*Math.cos(a), py=cy+r*Math.sin(a); i?x.lineTo(px,py):x.moveTo(px,py); }
  x.closePath();
}
// Izrezan igralec na barvi ekipe: sij od spodaj, senca, poravnan na spodnji rob.
function _kcIzrez(x,img,X,Y,w,h,barva,{visina=.95}={}){
  // Sij je elipsa, ki pojenja znotraj okvirja — pravokoten sij je pustil viden rob.
  x.save(); x.translate(X+w/2,Y+h*.64); x.scale(w*.49,h*.36);
  const g=x.createRadialGradient(0,0,0,0,0,1);
  g.addColorStop(0,_kcA(barva,.75)); g.addColorStop(.5,_kcA(barva,.32)); g.addColorStop(1,_kcA(barva,0));
  x.fillStyle=g; x.fillRect(-1,-1,2,2); x.restore();
  let vh=h*visina, vw=img.naturalWidth*vh/img.naturalHeight;
  if(vw>w*1.05){ vw=w*1.05; vh=img.naturalHeight*vw/img.naturalWidth; }
  x.save();
  x.shadowColor='rgba(0,0,0,.55)'; x.shadowBlur=Math.round(h*.05); x.shadowOffsetY=Math.round(h*.015);
  x.drawImage(img,X+(w-vw)/2,Y+h-vh,vw,vh);
  x.restore();
}
// Začetnici namesto fotografije (igralec brez slike pri KZS)
function _kcZacetnici(x,ime,X,Y,w,h,barva,brezPodlage){
  if(!brezPodlage){   // podlaga zbledi v desno, kot fotografija
    const g=x.createLinearGradient(X,Y,X+w,Y); g.addColorStop(0,_kcA(barva,.32)); g.addColorStop(1,_kcA(barva,0));
    x.fillStyle=g; x.fillRect(X,Y,w,h);
  }
  x.fillStyle='rgba(255,255,255,.55)'; x.font=`700 ${Math.round(Math.min(w,h)*0.42)}px ${_KC.FD}`;
  x.textAlign='center'; x.textBaseline='middle';
  x.fillText(String(ime||'').split(/\s+/).map(s=>s[0]||'').join('').slice(0,2).toUpperCase(),X+w/2,Y+h/2);
  x.textAlign='left'; x.textBaseline='alphabetic';
}
// ─── ENOTEN BARVNI JEZIK MOČI (uporabljen v 2K, bElo, power, dashboard) ───
// Pomen barv je povsod enak: zlato=elita, zeleno=odličen, modro=dober, vijola=povprečen, siva=pod.
const TIER_COLORS={elita:'#fbbf24',odlicen:'#34d399',dober:'#3b82f6',povprecen:'#a855f7',pod:'#94a3b8'};
function ovrColor(ovr){
  return ovr>=90?TIER_COLORS.elita:ovr>=82?TIER_COLORS.odlicen:ovr>=74?TIER_COLORS.dober:ovr>=66?TIER_COLORS.povprecen:TIER_COLORS.pod;
}

async function open2KCard(pIdx){
  const p=P[pIdx];
  if(!p)return;
  if(_isExcludedTeam(p[F.team])){toast('Cedevita Olimpija igra le končnico — premalo podatkov za 2K kartico','🏀');return;}
  // Prag sledi sezoni (prej fiksno 5 — po treh kolih kartice ni imel nihce).
  const _min2k=pragTekem(5);
  if(P.filter(x=>x[F.pid]===p[F.pid]).reduce((s,x)=>s+x[F.T],0)<_min2k){toast(`Premalo tekem za 2K kartico (najmanj ${_min2k})`,'ⓘ');return;}
  let merged=[...p]; const teams=new Set([p[F.team]]);
  P.forEach(x=>{ if(x!==p && x[F.pid]===p[F.pid]){
    teams.add(x[F.team]);
    [F.T,F.MIN,F.fg2m,F.fg2a,F.fg3m,F.fg3a,F.ftm,F.fta,F.toc,F.nap,F.obr,F.pod,F.sto,F.izs,F.izg,F.pz,F.blk,F.pre,F.pm,F.efe,F.pip,F.fb,F.sc].forEach(fi=>merged[fi]+=x[fi]);
  }});
  const teamLabel=[...teams].join(' / ');
  const be=computeBElo().ratings[merged[F.pid]];
  await Promise.all([naloziOvrPrior(), loadRosters()]);
  const _o=izracunajOVR(merged)||{ovr:bEloToOvr(be)||60};
  const ovr=_o.ovr;
  // podnapis pod OVR: od kod je ocena (letos / letos + lani)
  const ovrVir=_o.qLani!=null?`letos ${Math.round(_o.utezLetos*100)} % · lani ${100-Math.round(_o.utezLetos*100)} %`:izTekem(merged[F.T]);
  // mesto v ligi med igralci, ki imajo kartico (isti prag, brez izločenih ekip)
  const ovri=getLeaguePlayers().filter(q=>q[F.T]>=_min2k&&!_isExcludedTeam(q[F.team]))
    .map(q=>(izracunajOVR(q)||{}).ovr).filter(v=>v!=null);
  const mesto=1+ovri.filter(v=>v>ovr).length;
  const polna=leagueHasFullStats();
  const {v:attrs,s:attrsS}=atributiZaKartico(merged,_o,polna?computePlayerAttributes(merged):computePlayerAttributesOsnovni(merged));
  const atributi=polna
    ?[['MET',attrs.met],['RAKETA',attrs.napad],['PODAJA',attrs.podaja],['SKOK',attrs.skok],['OBRAMBA',attrs.obramba],['EFEKT',attrs.efekt]]
    :[['TOČKE',attrs.tocke],['ZA 3',attrs.za3],['ZA 2',attrs.za2],['PROSTI',attrs.prosti]];
  const badges=computeBadges(merged,attrsS,_o);
  const t=Math.max(merged[F.T],1);
  const sezona=polna
    ?[[fmt(merged[F.toc]/t),'TOČK'],[fmt((merged[F.nap]+merged[F.obr])/t),'SKOKOV'],[fmt(merged[F.pod]/t),'PODAJ']]
    :[[fmt(merged[F.toc]/t),'TOČK'],[fmt(merged[F.fg3m]/t),'TROJK'],[merged[F.fta]>0?Math.round(merged[F.ftm]/merged[F.fta]*100)+'%':'—','PROSTI']];
  const prva=(teamLabel||'').split(' / ')[0];
  draw2KCard({
    pid:merged[F.pid], name:merged[F.name], team:teamLabel, born:merged[F.born], games:merged[F.T],
    ovr, ovrVir, mesto, nKartic:ovri.length, atributi, badges, sezona,
    color:barvaEkipe(prva),
    logoUrl:teamLogoUrl(prva),
    photoUrl:playerPhotoUrl(merged[F.pid]),
    logoLocal:teamLogoLocal(teamLabel),
    photoLocal:playerPhotoLocal(merged[F.pid])
  });
  _shareName=merged[F.name].replace(/\s+/g,'_')+'_2K';
  pokaziOverlay('share-overlay');document.body.style.overflow='hidden';
}

// ═══ POKONČNI KARTICI: 2K in sezonska (Deli) — 1080 x 1350, Instagram 4:5 ═══
// Isti okvir: temna kartica s sijem v barvi ekipe, desno fotografija, ki
// zbledi v kartico, logo v kotu, spodaj priimek velik in ime nad njim.
// Ime in ekipa se računata OD SPODAJ navzgor: daljše ime potisne vsebino nad
// njim višje, nikoli čez ploščice spodaj.
//
// Risanje čaka na slike. Kartica, ki se je začela kasneje (drug igralec, iz 2K
// na Deli), ima prednost — prejšnja na zaslon ne pride.
let _kcRis=0;
async function _kcNaZaslon(id,W,H,narisi){
  const moj=++_kcRis;
  const vid=document.getElementById(id);
  // do konca risanja prazna kartica, ne prejšnja
  vid.width=W; vid.height=H; const x0=vid.getContext('2d'); x0.fillStyle='#050506'; x0.fillRect(0,0,W,H);
  const cv=document.createElement('canvas'); cv.width=W; cv.height=H;
  await narisi(cv);
  if(moj!==_kcRis)return;
  vid.width=W; vid.height=H; vid.getContext('2d').drawImage(cv,0,0);
}
const _KK={W:1080,H:1350,O:24,M:72,R:44};
async function _kcKarticaPodlaga(x,d){
  const K=_KC, {W,H,O,R}=_KK, col=d.color;
  x.imageSmoothingEnabled=true; x.imageSmoothingQuality='high';
  await _kcPisave();
  const [foto,logo,izrez]=await Promise.all([_loadImg(d.photoLocal||d.photoUrl,{w:700}),_loadImg(d.logoLocal||d.logoUrl,{w:200}),
    d.pid?_loadImg(playerCutoutLocal(d.pid)):null]);
  x.fillStyle='#050506'; x.fillRect(0,0,W,H);
  x.save(); _kcRR(x,O,O,W-2*O,H-2*O,R); x.clip();     // restore v _kcKarticaOkvir
  x.fillStyle=K.KARTA; x.fillRect(0,0,W,H);
  const sij=x.createRadialGradient(W*0.68,360,30,W*0.68,360,640);
  sij.addColorStop(0,_kcA(col,.5)); sij.addColorStop(.6,_kcA(col,.12)); sij.addColorStop(1,_kcA(col,0));
  x.fillStyle=sij; x.fillRect(0,0,W,H);
  // tanke diagonalne črte — tekstura kartice
  x.save(); x.globalAlpha=.03; x.strokeStyle='#fff'; x.lineWidth=2;
  for(let i=-H;i<W;i+=24){ x.beginPath(); x.moveTo(i,0); x.lineTo(i+H,H); x.stroke(); }
  x.restore();
  // fotografija desno; brez nje velik, zbledel logo ekipe (ali začetnici)
  const fX=360, fY=O, fW=W-O-fX, fH=860-O;
  if(izrez) _kcIzrez(x,izrez,fX,fY+40,fW,fH-40,col,{visina:.96});
  else if(!_kcFoto(x,foto,fX,fY,fW,fH,{levo:300,spodaj:400,vinjeta:.78})){
    x.save(); x.globalAlpha=.16;
    if(logo){ const v=440, sk=Math.min(v/logo.naturalWidth,v/logo.naturalHeight);
      try{ x.drawImage(logo, fX+fW/2-logo.naturalWidth*sk/2+40, 330-logo.naturalHeight*sk/2, logo.naturalWidth*sk, logo.naturalHeight*sk); }catch(e){} }
    else _kcZacetnici(x,d.name,fX+120,fY+80,fW-200,fH-300,col,true);
    x.restore();
  }
  // spodnji del brez sija — ime in ploščice na mirni podlagi
  const spod=x.createLinearGradient(0,700,0,960);
  spod.addColorStop(0,_kcA(K.KARTA,0)); spod.addColorStop(1,K.KARTA);
  x.fillStyle=spod; x.fillRect(0,700,W,H-700);
  // logo ekipe zgoraj desno
  if(logo){
    const lr=50, lx=W-O-34-lr, ly=O+34+lr;
    x.beginPath(); x.arc(lx,ly,lr,0,Math.PI*2); x.fillStyle='rgba(8,8,10,.72)'; x.fill();
    x.strokeStyle='rgba(255,255,255,.12)'; x.lineWidth=2; x.stroke();
    const ls=66, sk=Math.min(ls/logo.naturalWidth,ls/logo.naturalHeight);
    try{ x.drawImage(logo,lx-logo.naturalWidth*sk/2,ly-logo.naturalHeight*sk/2,logo.naturalWidth*sk,logo.naturalHeight*sk); }catch(e){}
  }
  // liga in sezona zgoraj levo
  x.textAlign='left';
  x.fillStyle=K.MUT; x.font=`600 30px ${K.FD}`; _kcRazmik(x,3);
  x.fillText(`${(getLg().name||'').toUpperCase()} · ${seasonLabel()}`, _KK.M, 108);
  _kcRazmik(x,0);
}
// Ekipa, priimek in ime nad vrstico ekY; vrne vrh bloka.
function _kcKarticaIme(x,d,ekY){
  const K=_KC, {W,M}=_KK;
  x.fillStyle=d.color; x.beginPath(); x.arc(M+9,ekY-9,9,0,Math.PI*2); x.fill();
  x.font=`600 28px ${K.FI}`; x.fillStyle=K.TXT;
  const ekipa=_kcSkrajsaj(x,d.team,W-2*M-360);
  x.fillText(ekipa, M+30, ekY);
  const ew=x.measureText(ekipa).width;
  x.fillStyle=K.MUT; x.font=`500 26px ${K.FI}`;
  x.fillText(`  ·  ${d.born||''}  ·  ${nTekem(d.games)}`, M+30+ew, ekY);
  const {ime,priimek}=_kcIme(d.pid,d.name);
  const pr=_kcPriimek(x,priimek.toUpperCase(),W-2*M,140,78,true,K.FD);
  let py=ekY-56;
  x.fillStyle=K.TXT; x.font=`700 ${pr.v}px ${K.FD}`;
  for(let i=pr.vrstice.length-1;i>=0;i--){ x.fillText(pr.vrstice[i], M-4, py); if(i)py-=Math.round(pr.v*0.9); }
  let vrh=py-pr.v*0.72;
  if(ime){
    x.fillStyle=K.SUB; x.font=`600 34px ${K.FI}`; _kcRazmik(x,4);
    x.fillText(_kcSkrajsaj(x,ime.toUpperCase(),W-2*M), M, vrh-18);
    _kcRazmik(x,0); vrh-=18+34;
  }
  return vrh;
}
// Mreža ploščic nad nogo; vrne vrh mreže. Vsaka ploščica: [oznaka, vrednost, barva, opomba?, delež 0..1?]
function _kcKarticaPloscice(x,ploscice,noga){
  const K=_KC, {W,M}=_KK;
  const n=ploscice.length, stolpcev=n>4?3:2, vrstic=Math.ceil(n/stolpcev), gap=12, tH=92;
  const tW=(W-2*M-(stolpcev-1)*gap)/stolpcev;
  const top=noga-44-vrstic*tH-(vrstic-1)*gap;
  ploscice.forEach(([l,v,c,opomba,delez],i)=>{
    const tx=M+(i%stolpcev)*(tW+gap), ty=top+Math.floor(i/stolpcev)*(tH+gap);
    _kcRR(x,tx,ty,tW,tH,18); x.fillStyle='rgba(255,255,255,.035)'; x.fill();
    x.strokeStyle='rgba(255,255,255,.07)'; x.lineWidth=1.5; x.stroke();
    const vs=String(v);
    x.font=`700 62px ${K.FD}`;
    const vSir=Math.max(x.measureText(vs).width,x.measureText('99').width);
    const vel=_kcVelikost(x,vs,tW*0.5,62,40,700,K.FD);
    x.fillStyle=c; x.font=`700 ${vel}px ${K.FD}`; x.fillText(vs, tx+22, ty+68);
    const lx=tx+22+Math.min(vSir,tW*0.5)+18, bw=tx+tW-22-lx;
    x.fillStyle=K.TXT; x.font=`700 19px ${K.FI}`; _kcRazmik(x,2.5); x.fillText(_kcSkrajsaj(x,l,bw), lx, ty+40); _kcRazmik(x,0);
    if(delez!=null){
      _kcRR(x,lx,ty+54,bw,6,3); x.fillStyle='rgba(255,255,255,.08)'; x.fill();
      _kcRR(x,lx,ty+54,Math.max(6,bw*Math.min(1,delez)),6,3); x.fillStyle=c; x.fill();
    }else if(opomba){
      x.fillStyle=opomba.c||K.MUT; x.font=`600 19px ${K.FI}`; x.fillText(_kcSkrajsaj(x,opomba.t,bw), lx, ty+68);
    }
  });
  return top;
}
function _kcKarticaOkvir(x,barva){
  const K=_KC, {W,H,O,M,R}=_KK, noga=H-O-40;
  x.fillStyle=K.SUB; x.font=`600 22px ${K.FI}`; x.fillText(SITE_LABEL, M, noga);
  x.textAlign='right'; x.fillStyle=K.MUT; x.fillText('by Blaž Erčulj', W-M, noga); x.textAlign='left';
  x.restore();                                       // clip iz _kcKarticaPodlaga
  const ok=x.createLinearGradient(0,0,W,H);
  ok.addColorStop(0,barva); ok.addColorStop(.4,_kcA(barva,.18)); ok.addColorStop(.6,_kcA(barva,.18)); ok.addColorStop(1,barva);
  _kcRR(x,O+2,O+2,W-2*O-4,H-2*O-4,R-2); x.strokeStyle=ok; x.lineWidth=4; x.stroke();
}
const _kcNoga=()=>_KK.H-_KK.O-40;

// ═══ 2K KARTICA ═══
// Levo OVR, mesto v ligi in sezonsko povprečje; na dnu fotografije značke;
// spodaj atributi. Okvir in OVR v barvi razreda (zlato elita ... siva).
function draw2KCard(d){ return _kcNaZaslon('share-canvas',_KK.W,_KK.H,cv=>_narisi2K(cv,d)); }
async function _narisi2K(cv,d){
  const x=cv.getContext('2d'), K=_KC, {W,M}=_KK, oc=ovrColor(d.ovr);
  await _kcKarticaPodlaga(x,d);

  // ── OVR, mesto, izvor ocene, sezonsko povprečje ──
  x.fillStyle=oc; x.font=`700 260px ${K.FD}`;
  x.fillText(String(d.ovr), M-8, 338);
  x.fillStyle=K.TXT; x.font=`700 28px ${K.FI}`; _kcRazmik(x,6);
  x.fillText('OVR', M, 388);
  const ovrW=x.measureText('OVR').width;
  _kcRazmik(x,2); x.fillStyle=K.SUB; x.font=`600 24px ${K.FI}`;
  // mesto v ligi: do 10. mesta številka, sicer zgornji delež (zaokrožen na
  // 5 %) — a le v zgornji polovici; "top 80 %" bi pomenilo spodnjo petino.
  const delez=Math.max(5,Math.ceil(d.mesto/Math.max(d.nKartic,1)*20)*5);
  const mestoTxt=d.mesto<=10?`${d.mesto}. V LIGI`:delez<=50?`TOP ${delez} % LIGE`:'';
  if(mestoTxt)x.fillText(mestoTxt, M+ovrW+18, 388);
  _kcRazmik(x,0); x.fillStyle=K.MUT; x.font=`500 22px ${K.FI}`;
  x.fillText(`OVR iz igre · ${d.ovrVir}`, M, 424);
  let sx=M;
  d.sezona.forEach(([v,l])=>{
    x.fillStyle=K.TXT; x.font=`700 60px ${K.FD}`; x.fillText(String(v), sx, 524);
    const vw=x.measureText(String(v)).width;
    x.fillStyle=K.MUT; x.font=`600 18px ${K.FI}`; _kcRazmik(x,2); x.fillText(l, sx, 556); const lw=x.measureText(l).width; _kcRazmik(x,0);
    sx+=Math.max(vw,lw)+34;
  });

  // ── Spodaj navzgor: atributi, ime, značke ──
  // črta = položaj v razponu lige (od najslabšega do najboljšega možnega OVR)
  const [lo,hi]=OVR_RAZPON[currentLeague]||OVR_RAZPON.liga1;
  const aTop=_kcKarticaPloscice(x,d.atributi.map(([l,v])=>[l,v,ovrColor(v),null,Math.max(.04,(v-lo)/(hi-lo))]),_kcNoga());
  const vrh=_kcKarticaIme(x,d,aTop-34);
  if(d.badges.length){
    const r=40, korak=138, cy=vrh-30-56-r;
    // temna podlaga pod vrsto značk — čez svetle dele fotografije ostanejo berljive
    const bx0=W-M-d.badges.length*korak-14;
    _kcRR(x,bx0,cy-r-20,W-M+14-bx0,r*2+20+76,24);
    x.fillStyle='rgba(10,10,12,.6)'; x.fill(); x.strokeStyle='rgba(255,255,255,.06)'; x.lineWidth=1.5; x.stroke();
    d.badges.forEach((z,i)=>{
      const cx=W-M-korak/2-(d.badges.length-1-i)*korak;
      _kcSesterokotnik(x,cx,cy,r+6); x.fillStyle='rgba(8,8,10,.82)'; x.fill();
      _kcSesterokotnik(x,cx,cy,r); x.fillStyle=_kcA(z.s.c,.14); x.fill();
      x.strokeStyle=z.s.c; x.lineWidth=3; x.stroke();
      _kcIkona(x,z.ik,cx,cy,44,z.s.c,2.6);
      x.textAlign='center';
      x.shadowColor='rgba(0,0,0,.8)'; x.shadowBlur=10;
      x.fillStyle=K.TXT; x.font=`700 19px ${K.FI}`; x.fillText(z.l, cx, cy+r+34);
      x.fillStyle=z.s.c; x.font=`600 17px ${K.FD}`; _kcRazmik(x,2.5); x.fillText(z.s.ime, cx, cy+r+56); _kcRazmik(x,0);
      x.shadowBlur=0; x.textAlign='left';
    });
  }
  _kcKarticaOkvir(x,oc);
}

// ═══ SEZONSKA KARTICA (gumb Deli, Igralec sezone) ═══
// Točke na tekmo velike, pod njimi forma zadnjih tekem; spodaj ploščice s
// statistiko in mestom v ligi (ali povprečjem lige, kadar ni med prvimi 10).
// NAJ TEKMA = največ točk na eni tekmi letos.
// 3. SKL beleži le točke in mete, zato tam meti in najboljša tekma.
// Prej: rjav preliv, krog s fotografijo, v 3. SKL ničle pri skokih in podajah.
function openShareCard(pIdx,znak){
  const p=P[pIdx];
  if(!p)return;
  // Merge by pid for full-season totals
  let merged=[...p]; const teams=new Set([p[F.team]]);
  P.forEach(x=>{ if(x!==p && x[F.pid]===p[F.pid]){
    teams.add(x[F.team]);
    [F.T,F.MIN,F.fg2m,F.fg2a,F.fg3m,F.fg3a,F.ftm,F.fta,F.toc,F.nap,F.obr,F.pod,F.sto,F.izs,F.izg,F.pz,F.blk,F.pre,F.pm,F.efe,F.pip,F.fb,F.sc].forEach(fi=>merged[fi]+=x[fi]);
  }});
  const teamLabel=[...teams].join(' / ');
  const t=Math.max(merged[F.T],1), polna=leagueHasFullStats();
  // primerjalna skupina: igralci nad pragom tekem (kot drugje na strani)
  const pool=getLeaguePlayers().filter(q=>q[F.T]>=pragTekem(5));
  const tt=q=>Math.max(q[F.T],1);
  const naj=pid=>Math.max(0,...(playerGameLog[pid]||[]).map(g=>g.pts||0));
  // mesto v ligi (do 10.) ali povprečje lige
  const primerjaj=(vrednost,fn,fmtV)=>{
    const vals=pool.map(fn).filter(v=>v!=null);
    if(vrednost==null||!vals.length)return null;
    const mesto=1+vals.filter(v=>v>vrednost).length;
    if(mesto<=10)return {t:`${mesto}. v ligi`,c:mesto<=3?'#f5c451':_KC.TXT};
    return {t:`povpr. ${fmtV(vals.reduce((a,b)=>a+b,0)/vals.length)}`};
  };
  const f1=v=>fmt(v), fPct=v=>Math.round(v)+'%';
  const ts=tsOf(merged);
  const ploscice=polna?[
    ['SKOKI',fmt((merged[F.nap]+merged[F.obr])/t),primerjaj((merged[F.nap]+merged[F.obr])/t,q=>(q[F.nap]+q[F.obr])/tt(q),f1)],
    ['PODAJE',fmt(merged[F.pod]/t),primerjaj(merged[F.pod]/t,q=>q[F.pod]/tt(q),f1)],
    ['EFE',fmt(merged[F.efe]/t),primerjaj(merged[F.efe]/t,q=>q[F.efe]/tt(q),f1)],
    ['TS %',ts!=null?Math.round(ts)+'%':'—',primerjaj(ts,q=>tsOf(q),fPct)],
    ['MINUTE',fmt(merged[F.MIN]/t,0),primerjaj(merged[F.MIN]/t,q=>q[F.MIN]/tt(q),v=>fmt(v,0))],
    ['NAJ TEKMA',naj(merged[F.pid]),primerjaj(naj(merged[F.pid]),q=>naj(q[F.pid]),v=>fmt(v,0))],
  ]:[
    ['KOŠI ZA 2',fmt(merged[F.fg2m]/t),primerjaj(merged[F.fg2m]/t,q=>q[F.fg2m]/tt(q),f1)],
    ['TROJKE',fmt(merged[F.fg3m]/t),primerjaj(merged[F.fg3m]/t,q=>q[F.fg3m]/tt(q),f1)],
    ['PROSTI',merged[F.fta]>0?Math.round(merged[F.ftm]/merged[F.fta]*100)+'%':'—',
      merged[F.fta]>0?primerjaj(merged[F.ftm]/merged[F.fta]*100,q=>q[F.fta]>=4?q[F.ftm]/q[F.fta]*100:null,fPct):null],
    ['NAJ TEKMA',naj(merged[F.pid]),primerjaj(naj(merged[F.pid]),q=>naj(q[F.pid]),v=>fmt(v,0))],
  ];
  const tocMesto=primerjaj(merged[F.toc]/t,q=>q[F.toc]/tt(q),f1);
  // forma: točke na zadnjih (do) 6 tekmah, po vrsti
  const forma=(playerGameLog[merged[F.pid]]||[]).slice().sort((a,b)=>(a.round||0)-(b.round||0)).slice(-6).map(g=>g.pts||0);
  const prva=(teamLabel||'').split(' / ')[0];
  drawShareCard({
    pid:merged[F.pid], name:merged[F.name], team:teamLabel, born:merged[F.born], games:merged[F.T],
    pts:merged[F.toc]/t, tocMesto, min:polna?merged[F.MIN]/t:null, forma, ploscice, znak,
    color:barvaEkipe(prva),
    logoUrl:teamLogoUrl(prva),
    photoUrl:playerPhotoUrl(merged[F.pid]),
    logoLocal:teamLogoLocal(teamLabel),
    photoLocal:playerPhotoLocal(merged[F.pid])
  });
  _shareName=merged[F.name].replace(/\s+/g,'_');
  pokaziOverlay('share-overlay');document.body.style.overflow='hidden';
}

function drawShareCard(d){ return _kcNaZaslon('share-canvas',_KK.W,_KK.H,cv=>_narisiSezono(cv,d)); }
async function _narisiSezono(cv,d){
  const x=cv.getContext('2d'), K=_KC, {M}=_KK, col=d.color;
  await loadRosters();
  await _kcKarticaPodlaga(x,d);

  // ── Točke na tekmo ──
  let y=d.znak?380:338;
  if(d.znak){   // npr. "VODI ZA MVP" pri kartici igralca sezone
    x.font=`700 22px ${K.FI}`; _kcRazmik(x,3);
    const cw=x.measureText(d.znak).width+30;
    _kcRR(x,M,142,cw,40,20); x.fillStyle=col; x.fill();
    x.fillStyle='#fff'; x.textBaseline='middle'; x.fillText(d.znak, M+15, 163); x.textBaseline='alphabetic';
    _kcRazmik(x,0);
  }
  x.fillStyle=K.TXT; x.font=`700 ${_kcVelikost(x,fmt(d.pts),300,230,150,700,K.FD)}px ${K.FD}`;
  x.fillText(fmt(d.pts), M-6, y);
  x.font=`700 26px ${K.FI}`; _kcRazmik(x,5);
  x.fillText('TOČK / TEKMO', M, y+50);
  const lw=x.measureText('TOČK / TEKMO').width;
  if(d.tocMesto&&/v ligi/.test(d.tocMesto.t)){
    _kcRazmik(x,2); x.fillStyle=d.tocMesto.c||K.SUB; x.font=`600 24px ${K.FI}`;
    x.fillText(d.tocMesto.t.toUpperCase(), M+lw+18, y+50);
  }
  _kcRazmik(x,0); x.fillStyle=K.MUT; x.font=`500 22px ${K.FI}`;
  x.fillText(izTekem(d.games)+(d.min!=null?` · ${fmt(d.min,0)} min na tekmo`:''), M, y+86);

  // ── Forma: točke na zadnjih tekmah ──
  if(d.forma.length>=2){
    const top=y+136, vis=100, sir=44, gap=12, najv=Math.max(...d.forma,1);
    x.fillStyle=K.MUT; x.font=`600 18px ${K.FI}`; _kcRazmik(x,2);
    x.fillText('ZADNJE TEKME', M, top); _kcRazmik(x,0);
    d.forma.forEach((v,i)=>{
      const h=Math.max(6,vis*v/najv), bx=M+i*(sir+gap), by=top+44+vis-h;
      _kcRR(x,bx,by,sir,h,8); x.fillStyle=i===d.forma.length-1?col:'rgba(255,255,255,.22)'; x.fill();
      x.fillStyle=K.TXT; x.font=`700 26px ${K.FD}`; x.textAlign='center';
      x.fillText(String(v), bx+sir/2, by-8); x.textAlign='left';
    });
  }

  // ── Spodaj navzgor: ploščice, ime ──
  const pTop=_kcKarticaPloscice(x,d.ploscice.map(([l,v,op])=>[l,v,K.TXT,op||null,null]),_kcNoga());
  _kcKarticaIme(x,d,pTop-34);
  _kcKarticaOkvir(x,col);
}

function _roundRect(ctx,x,y,w,h,r){
  ctx.beginPath();
  ctx.moveTo(x+r,y);
  ctx.arcTo(x+w,y,x+w,y+h,r);
  ctx.arcTo(x+w,y+h,x,y+h,r);
  ctx.arcTo(x,y+h,x,y,r);
  ctx.arcTo(x,y,x+w,y,r);
  ctx.closePath();
}

function downloadShare(){
  const cv=document.getElementById('share-canvas');
  try{
    cv.toBlob(blob=>{
      if(!blob){toast('Napaka pri shranjevanju','⚠️');return;}
      const url=URL.createObjectURL(blob);
      const a=document.createElement('a');
      a.href=url; a.download=_shareName+'_statistika.png';
      document.body.appendChild(a); a.click(); a.remove();
      setTimeout(()=>URL.revokeObjectURL(url),1000);
      toast('Kartica shranjena!', '📸');
    },'image/png');
  }catch(e){
    toast('Slike se ne dajo izvoziti. Poskusi screenshot.','⚠️');
  }
}
function closeShare(){skrijOverlay('share-overlay');}

// ═══════════════════════════════════════════════════
// ROUND CARD GENERATOR (IG Post 1:1 + Story 9:16)
// ═══════════════════════════════════════════════════
let _rcFormat='post', _rcRound=null;

// Preload an image, resolve with the Image (or null on fail)
// Load an image so it can be drawn on canvas AND exported (toBlob).
// Strategy: fetch as blob via CORS proxy -> objectURL -> Image. This guarantees
// the canvas is not tainted, because the blob is same-origin (objectURL).
// Load an image so it can be drawn on canvas AND exported (toBlob).
// objectURL from a fetched blob is same-origin, so the canvas never gets tainted.
// Try direct fetch first (works if KZS sends CORS headers), then proxies.
async function _blobToImg(blob){
  if(!blob||blob.size<100)return null;
  const objUrl=URL.createObjectURL(blob);
  return await new Promise(res=>{
    const im=new Image();
    im.onload=()=>res(im);
    im.onerror=()=>{URL.revokeObjectURL(objUrl);res(null);};
    im.src=objUrl;
  });
}
async function _loadImg(input, opts){
  if(!input)return null;
  opts=opts||{};
  const W=opts.w||0; // ciljana sirina za izboljsanje kakovosti
  // wsrv.nl parametri za vecjo, ostrejso sliko (server-side upscale + sharpen)
  const enh=W?('&w='+W+'&h='+W+'&fit=cover&output=png&q=95&sharp=1'):'&output=png&q=95';
  let sources=[];
  if(typeof input==='string'){
    const bare=input.replace(/^https?:\/\//,'');
    sources=[
      'https://wsrv.nl/?url='+encodeURIComponent(bare)+enh, // enhanced first for quality
      input,
      'https://images.weserv.nl/?url='+encodeURIComponent(bare)+enh,
      'https://corsproxy.io/?url='+encodeURIComponent(input),
      'https://api.allorigins.win/raw?url='+encodeURIComponent(input)];
  }else if(!input.remote){
    sources=[input.local].filter(Boolean);       // samo lastna datoteka (npr. izrez)
  }else{
    const bare=(input.remote||'').replace(/^https?:\/\//,'');
    const wsrvEnh='https://wsrv.nl/?url='+encodeURIComponent(bare)+enh;
    const weservEnh='https://images.weserv.nl/?url='+encodeURIComponent(bare)+enh;
    if(W){
      // Najprej lastna kopija (data/images, isti izvor): wsrv/weserv za fotografije
      // KZS vracata 404 (preverjeno 11.10.2026), zato je kartica vsakic najprej
      // cakala na dva neuspela poskusa.
      sources=[input.local, wsrvEnh, weservEnh, input.remote,
        'https://corsproxy.io/?url='+encodeURIComponent(input.remote||'')].filter(Boolean);
    }else{
      // Navaden prikaz: local first (hitro, same-origin)
      sources=[input.local, wsrvEnh, input.remote, weservEnh].filter(Boolean);
    }
  }
  for(const src of sources){
    try{
      const resp=await fetch(src,{cache:'force-cache'});
      if(!resp.ok)continue;
      const blob=await resp.blob();
      const img=await _blobToImg(blob);
      if(img&&img.naturalWidth>=8)return img;
    }catch(e){/* next */}
  }
  return null;
}

let _rcMode='rd'; // 'rd' = redni del, 'po' = končnica
function openRoundCard(mode){
  if(!allMatches.length){toast('Najprej naloži ligo','⏳');return;}
  _rcMode=mode||'rd';
  const sel=document.getElementById('rc-round-sel');
  if(_rcMode==='po'){
    // Playoff: list phases that have finished matches
    const pfPhases=['Osmina finala','Četrtfinale','Polfinale','Finale'];
    const present=pfPhases.filter(ph=>allMatches.some(m=>m.status==='FINISHED'&&m.competitions?.[0]?.competitionPhaseName===ph));
    if(!present.length){toast('Ni odigranih tekem končnice','🏆');return;}
    sel.innerHTML=present.reverse().map(ph=>`<option value="${ph}">${ph}</option>`).join('');
    _rcRound=present[0];
  }else{
    const rounds=[...new Set(allMatches.filter(m=>m.status==='FINISHED'&&m.competitions?.[0]?.competitionPhaseName==='Redni del'&&m.round).map(m=>m.round))].sort((a,b)=>b-a);
    if(!rounds.length){toast('Ni odigranih krogov','⏳');return;}
    sel.innerHTML=rounds.map(r=>`<option value="${r}">Krog ${r}</option>`).join('');
    _rcRound=rounds[0];
  }
  pokaziOverlay('roundcard-overlay');document.body.style.overflow='hidden';
  renderRoundCard();
}
function closeRoundCard(){skrijOverlay('roundcard-overlay');}
function setRoundCardFormat(fmt){
  _rcFormat=fmt;
  document.getElementById('rc-fmt-post').classList.toggle('active',fmt==='post');
  document.getElementById('rc-fmt-story').classList.toggle('active',fmt==='story');
  renderRoundCard();
}

// ═══ PETERKA KOLA (kartica za Instagram) ═══
// MVP kola velik s fotografijo, rezultatom in statistiko; pod njim štirje
// naslednji. Razvrstitev = Game Score tekme (+10 % za zmago), enako kot MVP
// kola na strani.
// Vsaka kartica igralca se postavi sama (_kcPeterkaIgralec): statistika je
// pripeta na dno, ime in ekipa tečeta od vrha. Če se srečata, se priimek
// zmanjša, nato gre v eno vrstico in se skrajša. Prej je bila vsaka vrstica na
// fiksni višini in dolgo ime (Bright Ogbemudia Nosakhare, 2. SKL, 2. krog) je
// v dveh vrsticah prekrilo ekipo in statistiko; pri malih karticah je
// statistika tekla čez desni rob.
async function _kcPeterkaIgralec(x,e,o){
  const K=_KC, {X,Y,w,h,mvp,story,ACC,mesto}=o;
  const tc=barvaEkipe(e.game.team);
  const r=mvp?30:22;
  // podlaga
  x.save(); _kcRR(x,X,Y,w,h,r); x.clip();
  x.fillStyle=K.KART; x.fillRect(X,Y,w,h);
  const sij=x.createRadialGradient(X,Y+h*0.4,10,X,Y+h*0.4,(mvp?1.1:0.9)*h+w*0.2);
  sij.addColorStop(0,_kcA(tc,mvp?.34:.26)); sij.addColorStop(1,_kcA(tc,0));
  x.fillStyle=sij; x.fillRect(X,Y,w,h);
  // fotografija levo, desni rob zbledi v kartico
  const fW=Math.round(mvp?(story?400:310):(story?190:150));
  const izrez=await _loadImg(playerCutoutLocal(e.p[F.pid]));
  const im=izrez?null:await _loadImg(playerPhotoLocal(e.p[F.pid]),{w:fW*2});
  if(izrez) _kcIzrez(x,izrez,X,Y+(mvp?18:10),fW,h-(mvp?18:10),tc,{visina:.97});
  else if(!_kcFoto(x,im,X,Y,fW,h,{desno:Math.round(fW*0.38),vinjeta:.45})) _kcZacetnici(x,e.p[F.name],X,Y,fW,h,tc);
  x.restore();
  if(mvp){ _kcRR(x,X+1,Y+1,w-2,h-2,r); x.strokeStyle=_kcA(ACC,.55); x.lineWidth=2; x.stroke(); }
  // logo ekipe v desnem zgornjem kotu MVP kartice (nad priimkom, zato ga ne prekrije)
  if(o.logo){
    const lv=o.logoVel, sk=Math.min(lv/o.logo.naturalWidth,lv/o.logo.naturalHeight);
    const lw=o.logo.naturalWidth*sk, lh=o.logo.naturalHeight*sk;
    try{ x.drawImage(o.logo, X+w-32-lv+(lv-lw)/2, Y+30+(lv-lh)/2, lw, lh); }catch(e){}
  }
  // mesto (mali kartici) v kotu fotografije
  if(!mvp){
    const mr=story?24:20, mx=X+14+mr, my=Y+14+mr;
    x.beginPath(); x.arc(mx,my,mr,0,Math.PI*2); x.fillStyle='rgba(8,8,10,.8)'; x.fill();
    x.strokeStyle='rgba(255,255,255,.18)'; x.lineWidth=1.5; x.stroke();
    x.fillStyle=K.TXT; x.font=`700 ${story?30:26}px ${K.FD}`; x.textAlign='center'; x.textBaseline='middle';
    x.fillText(String(mesto), mx, my+1); x.textAlign='left'; x.textBaseline='alphabetic';
  }

  // ── besedilni stolpec ──
  // Široka in nizka kartica (zgodba): statistika desno, sredinsko — spodaj bi
  // priimku pobrala skoraj vso višino.
  const siroka=!mvp&&w/h>3.4;
  const zlozeno=mvp||siroka;                 // oznaka pod številko, ne ob njej
  const pad=mvp?32:siroka?30:20;
  const tx=X+fW+(mvp?8:4);
  const s=story?1.18:1;
  const V=mvp
    ?{chip:Math.round(22*s),ime:Math.round(28*s),prMax:Math.round(96*s),prMin:Math.round(50*s),ekipa:Math.round(26*s),stV:Math.round(78*s),stL:Math.round(21*s)}
    :siroka?{chip:0,ime:22,prMax:62,prMin:34,ekipa:22,stV:64,stL:19}
    :{chip:0,ime:Math.round(19*s),prMax:Math.round(46*s),prMin:Math.round(30*s),ekipa:Math.round(19*s),stV:Math.round(40*s),stL:Math.round(19*s)};

  // statistika: vrednosti zmanjšamo, dokler ne gredo v širino, nato odvzamemo zadnjo
  let stat=o.stat(e.game, mvp);
  let stV=V.stV, razmik=mvp?Math.round(34*s):siroka?30:Math.round(16*s);
  const sirine=()=>stat.map(([v,l])=>{
    x.font=`700 ${stV}px ${K.FD}`; const vw=x.measureText(String(v)).width;
    x.font=zlozeno?`500 ${V.stL}px ${K.FI}`:`600 ${V.stL}px ${K.FD}`; const lw=x.measureText(l).width;
    return {vw,lw,sw:zlozeno?Math.max(vw,lw):vw+6+lw}; });
  const izmeri=()=>sirine().reduce((a,b)=>a+b.sw,0)+razmik*(stat.length-1);
  // široka: stolpec statistike enako širok na vseh karticah, da so ločilne črte poravnane
  const najvec=siroka?Math.round(w*0.25):X+w-pad-tx;
  while(izmeri()>najvec && stV>V.stV*0.7){ stV-=2; razmik=Math.max(10,razmik-2); }
  while(izmeri()>najvec && stat.length>1) stat=stat.slice(0,-1);
  const stSir=izmeri();
  const tW=siroka?X+w-pad-najvec-40-tx:X+w-pad-tx;
  let stY, meja;
  if(siroka){ stY=Y+h/2+stV*0.36+(V.stL+8)/2; meja=Y+h-16; }
  else { stY=Y+h-(mvp?Math.round(34*s):Math.round(22*s)); meja=stY-(mvp?V.stL+8:0)-stV*0.74-(mvp?18:10); }

  // ime, priimek, ekipa od vrha; če ne gre nad statistiko, manjšamo
  const {ime,priimek}=_kcIme(e.p[F.pid],e.p[F.name]);
  const iz=o.izid(e.game);
  const ekTxt=mvp
    ? e.game.team+(iz?` · ${iz.zmaga?'zmaga':'poraz'} ${iz.txt}`:'')
    : (siroka?e.game.team:(TEAM_SHORT[e.game.team]||e.game.team))+(iz?` · ${iz.zmaga?'zmaga':'poraz'} ${siroka?iz.txt:iz.txt.split(' ')[0]}`:'');
  // MVP: če ekipa in izid ne gresta v eno vrstico, gre izid v svojo
  x.font=`500 ${V.ekipa}px ${K.FI}`;
  const ekVrstice=(mvp&&iz&&x.measureText(ekTxt).width>tW-30)
    ?[e.game.team,`${iz.zmaga?'zmaga':'poraz'} ${iz.txt}`]:[ekTxt];
  const vrh0=Y+(mvp?Math.round(34*s):Math.round(20*s));
  let prMax=V.prMax, dve=mvp, kazeIme=!!ime, plan;
  for(let poskus=0;poskus<40;poskus++){
    let y=vrh0;
    if(mvp) y+=V.chip+22;                         // znak MVP
    if(kazeIme) y+=V.ime+(mvp?10:6);
    const pr=_kcPriimek(x,priimek.toUpperCase(),tW,prMax,Math.min(prMax,V.prMin),dve,K.FD);
    const prY=[]; pr.vrstice.forEach((_,i)=>{ y+=i?Math.round(pr.v*0.9):Math.round(pr.v*0.78); prY.push(y); });
    y+=V.ekipa+(mvp?20:12);
    const ekY=y;
    y+=(ekVrstice.length-1)*Math.round(V.ekipa*1.35);
    plan={pr,prY,ekY,kazeIme,dno:y+V.ekipa*0.25};
    if(y<=meja) break;
    if(prMax>V.prMin) prMax-=4;
    else if(dve) { dve=false; prMax=V.prMax; }
    else if(kazeIme) { kazeIme=false; prMax=V.prMax; }
    else break;
  }
  // široka kartica: besedilni blok navpično na sredino
  const dy=siroka?Math.round(Y+(h-(plan.dno-vrh0))/2-vrh0):0;
  let y=vrh0+dy;
  if(mvp){
    x.font=`700 ${V.chip}px ${K.FI}`; _kcRazmik(x,3);
    const ct=o.mvpNapis, cw=x.measureText(ct).width+28, ch=V.chip+16;
    _kcRR(x,tx,y,cw,ch,ch/2); x.fillStyle=ACC; x.fill();
    x.fillStyle='#fff'; x.textBaseline='middle'; x.fillText(ct, tx+14, y+ch/2+1); x.textBaseline='alphabetic';
    _kcRazmik(x,0);
    y+=V.chip+22;
  }
  if(plan.kazeIme){
    x.fillStyle=K.SUB; x.font=`600 ${V.ime}px ${K.FI}`; _kcRazmik(x,mvp?3:1.5);
    x.fillText(_kcSkrajsaj(x,ime.toUpperCase(),tW-(o.logo?o.logoVel+16:0)), tx, y+V.ime); _kcRazmik(x,0);
  }
  x.fillStyle=K.TXT; x.font=`700 ${plan.pr.v}px ${K.FD}`;
  plan.pr.vrstice.forEach((v,i)=>x.fillText(v, tx-2, plan.prY[i]+dy));
  // ekipa z barvno piko
  const dr=mvp?8:6, ekY=plan.ekY+dy;
  x.fillStyle=tc; x.beginPath(); x.arc(tx+dr, ekY-V.ekipa*0.36, dr, 0, Math.PI*2); x.fill();
  x.fillStyle=K.SUB; x.font=`500 ${V.ekipa}px ${K.FI}`;
  ekVrstice.forEach((t,i)=>x.fillText(_kcSkrajsaj(x,t,tW-dr*2-10), tx+dr*2+10, ekY+i*Math.round(V.ekipa*1.35)));
  // statistika
  const sw=sirine();
  let sx=siroka?X+w-pad-stSir:tx;
  if(siroka){ x.fillStyle='rgba(255,255,255,.08)'; x.fillRect(X+w-pad-najvec-22, Y+22, 1.5, h-44); }
  stat.forEach(([v,l],k)=>{
    const {vw,lw}=sw[k];
    x.fillStyle=K.TXT; x.font=`700 ${stV}px ${K.FD}`;
    if(zlozeno){
      x.fillText(String(v), sx, stY-V.stL-8);
      x.fillStyle=K.MUT; x.font=`500 ${V.stL}px ${K.FI}`; x.fillText(l, sx, stY);
      // MVP: enakomerno čez širino stolpca, a ne preveč narazen
      sx+=mvp?Math.max(Math.max(vw,lw)+razmik, Math.min(tW/stat.length, Math.round(170*s))):Math.max(vw,lw)+razmik;
    }else{
      x.fillText(String(v), sx, stY);
      x.fillStyle=K.MUT; x.font=`600 ${V.stL}px ${K.FD}`; x.fillText(l, sx+vw+6, stY);
      sx+=vw+6+lw+razmik;
    }
  });
}

// Risanje čaka na slike, zato se lahko začne novo (drug krog, drug format),
// preden je staro končano — prej sta se risala čez isti canvas in na sliki
// je bila mešanica obeh. Zdaj vsak riše v svoj canvas, na zaslon gre zadnji.
let _rcRis=0;
async function renderRoundCard(){
  const moj=++_rcRis;
  const cv=document.createElement('canvas');
  await _narisiRoundCard(cv);
  if(moj!==_rcRis)return;
  const vid=document.getElementById('rc-canvas');
  vid.width=cv.width; vid.height=cv.height;
  vid.getContext('2d').drawImage(cv,0,0);
}
async function _narisiRoundCard(cv){
  const sel=document.getElementById('rc-round-sel');
  const val=sel.value;
  const isPlayoff=_rcMode==='po';
  _rcRound=isPlayoff?val:(parseInt(val)||_rcRound);
  const isStory=_rcFormat==='story';
  const W=1080, H=isStory?1920:1080;
  cv.width=W;cv.height=H;
  const x=cv.getContext('2d');
  x.imageSmoothingEnabled=true;x.imageSmoothingQuality='high';
  await Promise.all([_kcPisave(), loadRosters()]);
  const K=_KC;
  const ACC=currentLeague==='liga2'?'#3b82f6':currentLeague==='liga3'?'#a855f7':'#f97316';
  const polna=leagueHasFullStats();

  // ── Podatki ──
  let ekipa=[], naslov;
  if(isPlayoff){
    const roundMatches=allMatches.filter(m=>m.status==='FINISHED'&&m.competitions?.[0]?.competitionPhaseName===_rcRound);
    const ids=new Set(roundMatches.map(m=>m.id)), videni=new Set(), sc=[];
    P.forEach((p,pi)=>{
      if(videni.has(p[F.pid]))return; videni.add(p[F.pid]);
      const pgs=(playerGameLog[p[F.pid]]||[]).filter(g=>ids.has(g.matchId)); if(!pgs.length)return;
      const avg=k=>pgs.reduce((s,g)=>s+(g[k]||0),0)/pgs.length;
      const gs=gameScore({pts:avg('pts'),fgm:avg('fgm'),fga:avg('fga'),ftm:avg('ftm'),fta:avg('fta'),orb:avg('orb'),drb:avg('drb'),stl:avg('stl'),ast:avg('ast'),blk:avg('blk'),pf:avg('pf'),tov:avg('tov')});
      const r=k=>Math.round(avg(k));
      sc.push({p,pi,s:gs,game:{pts:r('pts'),reb:r('reb'),ast:r('ast'),efe:r('efe'),fgm:r('fgm'),ftm:r('ftm'),fta:r('fta'),team:pgs[0].team,matchId:null},povp:pgs.length});
    });
    ekipa=sc.sort((a,b)=>b.s-a.s).slice(0,5);
    naslov=['PETERKA',_rcRound.toUpperCase()];
  }else{
    ekipa=getMvpByRound(_rcRound,5)||[];
    naslov=['PETERKA',`${_rcRound}. KROGA`];
  }
  const izid=g=>{
    if(!g||!g.matchId)return null;
    const m=allMatches.find(z=>z.id===g.matchId); if(!m)return null;
    const doma=m.firstTeamName===g.team;
    const a=doma?m.firstTeamScore:m.secondTeamScore, b=doma?m.secondTeamScore:m.firstTeamScore;
    const nasp=doma?m.secondTeamName:m.firstTeamName;
    return {zmaga:a>b, txt:`${a}:${b} proti ${TEAM_SHORT[nasp]||nasp}`};
  };
  // 3. SKL nima skokov in podaj: tam točke, koši iz igre in prosti meti
  const stat=(g,mvp)=>polna
    ? (mvp?[[g.pts,'točk'],[g.reb,'skokov'],[g.ast,'podaj'],[Math.round(g.efe),'EFE']]
          :[[g.pts,'TOČ'],[g.reb,'SKO'],[g.ast,'POD']])
    : (mvp?[[g.pts,'točk'],[g.fgm||0,'košev iz igre'],[`${g.ftm||0}/${g.fta||0}`,'prosti meti']]
          :[[g.pts,'TOČ'],[g.fgm||0,'KOŠ'],[`${g.ftm||0}/${g.fta||0}`,'PM']]);

  // ── Ozadje ──
  x.fillStyle=K.BG; x.fillRect(0,0,W,H);
  const sij=x.createRadialGradient(W*0.85,0,20,W*0.85,0,W*0.9);
  sij.addColorStop(0,_kcA(ACC,.2)); sij.addColorStop(1,_kcA(ACC,0));
  x.fillStyle=sij; x.fillRect(0,0,W,H);
  x.save(); x.globalAlpha=.025; x.strokeStyle='#fff'; x.lineWidth=2;
  for(let i=-H;i<W;i+=24){ x.beginPath(); x.moveTo(i,0); x.lineTo(i+H,H); x.stroke(); }
  x.restore();

  // ── Glava ──
  const M=isStory?64:56;
  let y=isStory?168:96;
  x.fillStyle=K.MUT; x.font=`600 ${isStory?32:28}px ${K.FD}`; _kcRazmik(x,3);
  x.fillText(`${(getLg().name||'').toUpperCase()} · ${seasonLabel()}`, M, y); _kcRazmik(x,0);
  const nv=_kcVelikost(x,naslov[0]+' '+naslov[1],W-2*M,isStory?132:100,56,700,K.FD);
  y+=Math.round(nv*(isStory?0.98:0.94));
  x.font=`700 ${nv}px ${K.FD}`;
  x.fillStyle=K.TXT; x.fillText(naslov[0]+' ', M, y);
  x.fillStyle=ACC; x.fillText(naslov[1], M+x.measureText(naslov[0]+' ').width, y);
  y+=isStory?44:34;

  // ── Noga ── (zgodba: metoda v svoji vrstici, sicer se dotakne naslova strani)
  const nogaY=H-(isStory?96:44);
  const metoda=`razvrstitev: Game Score${isPlayoff?'':' · zmaga +10 %'}`;
  x.fillStyle=ACC; x.fillRect(M, nogaY-(isStory?78:38), 56, 4);
  x.fillStyle=K.SUB; x.font=`600 ${isStory?26:22}px ${K.FI}`; x.fillText(SITE_LABEL, M, nogaY);
  x.fillStyle=K.MUT; x.font=`500 ${isStory?24:20}px ${K.FI}`;
  if(isStory) x.fillText(metoda, M, nogaY-38);
  else { x.textAlign='right'; x.fillText(metoda, W-M, nogaY); x.textAlign='left'; }

  if(!ekipa.length){
    x.fillStyle=K.SUB; x.font=`500 34px ${K.FI}`; x.fillText('Za ta krog še ni podatkov.', M, y+60);
    return;
  }

  // ── Razporeditev ──
  const dno=nogaY-(isStory?116:70), gap=isStory?20:18;
  const ostali=ekipa.slice(1,5), stolpcev=isStory?1:2, vrstic=Math.ceil(Math.max(ostali.length,1)/stolpcev);
  const mvpH=isStory?540:362;
  const kH=Math.min(isStory?232:200,(dno-(y+mvpH+gap)-(vrstic-1)*gap)/vrstic);
  const skupaj=mvpH+gap+vrstic*kH+(vrstic-1)*gap;
  y+=Math.max(0,(dno-y-skupaj)/2);                 // odvečni prostor enakomerno
  const skupno={story:isStory,ACC,stat,izid,mvpNapis:isPlayoff?'MVP KONČNICE':'MVP KROGA'};
  const mvpLogo=await _loadImg(teamLogoLocal(ekipa[0].game.team),{w:200});
  await _kcPeterkaIgralec(x,ekipa[0],{...skupno,X:M,Y:y,w:W-2*M,h:mvpH,mvp:true,mesto:1,logo:mvpLogo,logoVel:isStory?96:76});
  y+=mvpH+gap;
  const kW=(W-2*M-(stolpcev-1)*gap)/stolpcev;
  for(let k=0;k<ostali.length;k++){
    await _kcPeterkaIgralec(x,ostali[k],{...skupno,X:M+(k%stolpcev)*(kW+gap),Y:y+Math.floor(k/stolpcev)*(kH+gap),w:kW,h:kH,mvp:false,mesto:k+2});
  }
}

function openSeasonCard(){
  if(!P.length){toast('Najprej naloži ligo','⏳');return;}
  // Find player of the season (same logic as spotlight)
  const allLP=getLeaguePlayers();
  const maxGames=Math.max(...allLP.map(p=>p[F.T]),1);
  const minGames=Math.max(Math.ceil(maxGames*0.6),8);
  let LPa=allLP.filter(p=>p[F.T]>=minGames);
  if(LPa.length<3)LPa=allLP.filter(p=>p[F.T]>=Math.max(Math.ceil(maxGames*0.5),5));
  if(!LPa.length){toast('Premalo podatkov','⏳');return;}
  const isLiga3=currentLeague==='liga3';
  const score=calcMvpScore;   // isti izbor kot MVP
  const best=[...LPa].sort((a,b)=>score(b)-score(a))[0];
  const pIdx=P.findIndex(x=>x[F.pid]===best[F.pid]);
  if(pIdx>=0)openShareCard(pIdx,'VODI ZA MVP');
}

function downloadRoundCard(){
  const cv=document.getElementById('rc-canvas');
  try{
    cv.toBlob(blob=>{
      if(!blob){toast('Napaka pri shranjevanju','⚠️');return;}
      const url=URL.createObjectURL(blob);
      const a=document.createElement('a');
      a.href=url;a.download=`${_rcMode==='po'?'koncnica':'krog'}_${(''+_rcRound).replace(/\s+/g,'_')}_${_rcFormat}.png`;
      document.body.appendChild(a);a.click();a.remove();
      setTimeout(()=>URL.revokeObjectURL(url),1000);
      toast('Kartica kroga shranjena!','📸');
    },'image/png');
  }catch(e){
    toast('Slike se ne dajo izvoziti (CORS). Poskusi screenshot.','⚠️');
  }
}


// ═══ TEAM PROFILE OVERLAY ═══
function showTeamProfile(teamName){
  _routeWrite([currentLeague,'ekipa',teamName]);
  if(!teamName||!allMatches.length)return;
  const color=TEAM_COLORS[teamName]||'#f97316';
  const overlay=document.getElementById('team-overlay');
  // Compute team standings stats
  const allStats=computeTeamStats(allMatches,'all');
  const ts=allStats.find(t=>t.name===teamName);
  // Roster — players on this team
  const roster=P.filter(p=>p[F.team]===teamName).sort((a,b)=>(b[F.toc]/Math.max(b[F.T],1))-(a[F.toc]/Math.max(a[F.T],1)));
  // ELO
  let eloVal=null;
  try{const {ratings}=computeElo();eloVal=ratings[teamName];}catch(e){}
  const diff=ts?ts.ptsFor-ts.ptsAga:0;
  const grad=`linear-gradient(140deg,${_shade(color,8)},${_shade(color,-38)})`;
  const form=(ts?.form||[]).slice(-8).map(w=>`<span class="form-dot ${w?'w':'l'}">${w?'Z':'P'}</span>`).join('');

  const rosterHtml=roster.slice(0,15).map(p=>{
    const pIdx=P.indexOf(p);
    const t=Math.max(p[F.T],1);
    return `<div class="tp-roster-row" onclick="closeTeamProfile();showPlayer(${pIdx})">
      <span style="width:7px;height:7px;border-radius:50%;background:${color};flex-shrink:0"></span>
      <span class="tp-rr-name">${p[F.name]}</span>
      <span style="font-size:.6875rem;color:var(--mut);font-family:var(--fm)">${p[F.born]||''}</span>
      <span class="tp-rr-stat" style="color:${color}">${(p[F.toc]/t).toFixed(1)}</span>
      <span style="font-size:.6875rem;color:var(--mut)">tč</span>
    </div>`;
  }).join('');

  overlay.innerHTML=`<div class="tp-modal">
    <button class="tp-close" onclick="closeTeamProfile()">✕</button>
    <div class="tp-hero pl-team" style="--club:${barvaEkipe(teamName)};--tp-grad:${grad}">
      <div style="display:flex;align-items:center;gap:16px;margin-bottom:4px">
        <div style="width:84px;height:84px;background:rgba(255,255,255,.15);border-radius:18px;display:flex;align-items:center;justify-content:center;padding:12px;backdrop-filter:blur(8px);box-shadow:0 8px 24px -6px rgba(0,0,0,.4)">${teamLogoHtml(teamName,60)}</div>
        <div class="tp-name">${teamName}</div>
      </div>
      <div class="tp-rec">${ts?`${ts.W}-${ts.L} · ${Math.round(ts.W/Math.max(ts.T,1)*100)}% zmag`:'Ni podatkov rednega dela'}</div>
      <div class="tp-stats">
        ${ts?`<div class="tp-st"><div class="tp-st-v" data-count="${(ts.ptsFor/Math.max(ts.T,1)).toFixed(1)}" data-dec="1">0</div><div class="tp-st-l">Točk/tm</div></div>
        <div class="tp-st"><div class="tp-st-v" data-count="${(ts.ptsAga/Math.max(ts.T,1)).toFixed(1)}" data-dec="1">0</div><div class="tp-st-l">Prejetih</div></div>
        <div class="tp-st"><div class="tp-st-v" style="color:${diff>=0?'#fff':'rgba(255,255,255,.7)'}">${diff>=0?'+':''}${diff}</div><div class="tp-st-l">Razlika</div></div>`:''}
        ${eloVal?`<div class="tp-st"><div class="tp-st-v" data-count="${eloVal}">0</div><div class="tp-st-l">ELO</div></div>`:''}
      </div>
    </div>
    <div class="tp-body">
      <div class="ct-actions">${Court.teamStar(teamName)}${Portal.team(teamName)}${Tehnicne.button('ekipa',teamName)}</div>
      ${form?`<div style="display:flex;align-items:center;gap:10px;margin-bottom:18px"><span style="font-size:.7rem;color:var(--mut);font-family:var(--fm);letter-spacing:.08em">FORMA</span><div style="display:flex;gap:4px">${form}</div></div>`:''}
      ${(()=>{const tt=drawTeamTrend(teamName,color);return tt?`<div class="sec-head" style="--sh-c:${color};margin-top:0">Forma skozi sezono</div>${tt}<div style="height:20px"></div>`:'';})()}
      <div class="sec-head" style="--sh-c:${color};margin-top:0">Postava (${roster.length})</div>
      <div>${rosterHtml||'<div class="empty">Ni igralcev</div>'}</div>
      ${_kmNaVoljo()?`<div class="sec-head" style="--sh-c:${color};margin-top:22px">Karta metov</div><div id="km-ekipa"><div class="empty">Nalagam mete…</div></div>`:''}
    </div>
  </div>`;
  pokaziOverlay(overlay);
  document.body.style.overflow='hidden';
  requestAnimationFrame(()=>activateCounters(overlay));
  _kmNapolni('km-ekipa',m=>m.ekipa===normalizeTeamName(teamName));
}
function closeTeamProfile(){
  skrijOverlay('team-overlay');
  document.body.style.overflow='';
  _routeWrite(Tehnicne.returnPath(_routeTab()));
}

// ═══ HERO PARTICLES (subtle floating dots) ═══
let _heroRAF=null;
function initHeroParticles(){
  const cv=document.getElementById('hero-canvas');
  if(!cv)return;
  const ov=document.getElementById('hero-overlay');
  if(!ov||ov.style.display==='none')return;
  const x=cv.getContext('2d');
  function resize(){cv.width=ov.offsetWidth;cv.height=ov.offsetHeight;}
  resize();
  const N=Math.min(46,Math.floor(cv.width/30));
  const dots=[];
  const cols=['rgba(249,115,22,','rgba(96,165,250,','rgba(168,85,247,'];
  for(let i=0;i<N;i++){
    dots.push({
      x:Math.random()*cv.width,y:Math.random()*cv.height,
      vx:(Math.random()-0.5)*0.3,vy:(Math.random()-0.5)*0.3,
      r:1+Math.random()*2.5,
      col:cols[Math.floor(Math.random()*cols.length)],
      a:0.15+Math.random()*0.35
    });
  }
  if(_heroRAF)cancelAnimationFrame(_heroRAF);
  function tick(){
    const ovNow=document.getElementById('hero-overlay');
    if(!ovNow||ovNow.style.display==='none'){_heroRAF=null;return;}
    x.clearRect(0,0,cv.width,cv.height);
    // connections
    for(let i=0;i<dots.length;i++){
      const d=dots[i];
      d.x+=d.vx;d.y+=d.vy;
      if(d.x<0||d.x>cv.width)d.vx*=-1;
      if(d.y<0||d.y>cv.height)d.vy*=-1;
      for(let j=i+1;j<dots.length;j++){
        const d2=dots[j];
        const dx=d.x-d2.x,dy=d.y-d2.y,dist=Math.sqrt(dx*dx+dy*dy);
        if(dist<110){
          x.strokeStyle=`rgba(249,115,22,${0.06*(1-dist/110)})`;
          x.lineWidth=1;
          x.beginPath();x.moveTo(d.x,d.y);x.lineTo(d2.x,d2.y);x.stroke();
        }
      }
    }
    dots.forEach(d=>{
      x.fillStyle=d.col+d.a+')';
      x.beginPath();x.arc(d.x,d.y,d.r,0,Math.PI*2);x.fill();
    });
    _heroRAF=requestAnimationFrame(tick);
  }
  tick();
  if(!window._heroResizeBound){window._heroResizeBound=true;window.addEventListener('resize',()=>{if(document.getElementById('hero-overlay')?.style.display!=='none'){resize();}});}
}

// ═══ SKELETON LOADER ═══
function skeletonRows(n=8){
  let h='<div class="skel-tab">';
  for(let i=0;i<n;i++){
    const w=55+Math.random()*35;
    h+=`<div class="skel-row">
      <div class="skel skel-circle"></div>
      <div style="flex:1"><div class="skel skel-line" style="width:${w}%"></div></div>
      <div class="skel skel-line" style="width:40px"></div>
      <div class="skel skel-line" style="width:40px"></div>
    </div>`;
  }
  h+='</div>';
  return h;
}

// ═══ GLAVA NA TELEFONU: umik ob drsenju navzdol, vrnitev ob drsenju gor ═══
(function(){
  const mq=matchMedia('(max-width:640px)');
  let zadnji=scrollY, caka=false;
  addEventListener('scroll',()=>{
    if(caka)return; caka=true;
    requestAnimationFrame(()=>{
      caka=false;
      const y=scrollY, html=document.documentElement;
      // Odprt modal zaklene drsenje — glava naj ostane, kakrsna je bila.
      if(!mq.matches){ html.classList.remove('hdr-skrita'); zadnji=y; return; }
      if(document.body.style.overflow==='hidden'){ zadnji=y; return; }
      const h=(document.querySelector('.hdr')||{}).offsetHeight||0;
      // 8 px praga, da je ne premika tresenje prsta
      if(y<=h){ html.classList.remove('hdr-skrita'); zadnji=y; }
      else if(y>zadnji+8){ html.classList.add('hdr-skrita'); zadnji=y; }
      else if(y<zadnji-8){ html.classList.remove('hdr-skrita'); zadnji=y; }
    });
  },{passive:true});
})();

// ═══ MOBILE 'VEČ' SHEET ═══
function openMobileMore(){
  const el=document.getElementById('mobile-more');
  if(el)el.classList.add('open');
}
function closeMobileMore(){
  const el=document.getElementById('mobile-more');
  if(!el||!el.classList.contains('open'))return;
  _vt('list', ()=>el.classList.remove('open'));
}
// List se spusti in zavihek se zamenja v ISTEM prehodu — dva zaporedna bi se
// med seboj prekinila.
function mmGo(tab){
  const el=document.getElementById('mobile-more');
  const zdaj=((document.querySelector('.tab.active')||{}).id||'').replace('tab-','');
  _vt('list', ()=>{ if(el)el.classList.remove('open'); if(tab!==zdaj)_showTab(tab); });
}

// ═══ TOAST NOTIFICATIONS ═══
function toast(msg, icon='✓'){
  const wrap=document.getElementById('toast-wrap');
  if(!wrap)return;
  const el=document.createElement('div');
  el.className='toast';
  el.innerHTML=`<span class="toast-icon">${icon}</span>${msg}`;
  wrap.appendChild(el);
  setTimeout(()=>{el.classList.add('out');setTimeout(()=>el.remove(),300);},2200);
}

// ═══ SCROLL REVEAL ═══
let _revealObserver=null;
function initScrollReveal(){
  if(_revealObserver)_revealObserver.disconnect();
  _revealObserver=new IntersectionObserver((entries)=>{
    entries.forEach(e=>{
      if(e.isIntersecting){e.target.classList.add('in');_revealObserver.unobserve(e.target);}
    });
  },{threshold:0.08,rootMargin:'0px 0px -40px 0px'});
  document.querySelectorAll('.reveal:not(.in)').forEach(el=>_revealObserver.observe(el));
}
// Auto-apply reveal to cards in the active tab
function applyReveal(container){
  if(!container)return;
  const sel='.lc,.nerd-card,.att-card,.fstat,.live-card,.pbseries,.spotlight,.fmatch,.hcard';
  const vh=window.innerHeight;
  container.querySelectorAll(sel).forEach((el,i)=>{
    if(el.classList.contains('reveal')||el.classList.contains('in'))return;
    const top=el.getBoundingClientRect().top;
    if(top<vh*0.92){
      // Already in/near viewport — reveal immediately (no hidden state)
      el.classList.add('reveal','in');
    }else{
      el.classList.add('reveal');
      if(i%3===1)el.classList.add('d1');else if(i%3===2)el.classList.add('d2');
    }
  });
  initScrollReveal();
}

// ═══ CONFETTI (champion celebration) ═══
let _confettiRAF=null;
function fireConfetti(colors=['#fbbf24','#f97316','#22c55e','#3b82f6','#a855f7','#ffffff']){
  const cv=document.getElementById('confetti-canvas');
  if(!cv)return;
  cv.style.display='block';
  cv.width=window.innerWidth;cv.height=window.innerHeight;
  const x=cv.getContext('2d');
  const N=140;
  const parts=[];
  for(let i=0;i<N;i++){
    parts.push({
      x:Math.random()*cv.width,
      y:-20-Math.random()*cv.height*0.4,
      vx:(Math.random()-0.5)*3,
      vy:2+Math.random()*4,
      sz:5+Math.random()*7,
      rot:Math.random()*Math.PI,
      vr:(Math.random()-0.5)*0.3,
      col:colors[Math.floor(Math.random()*colors.length)],
      shape:Math.random()>0.5?'rect':'circ'
    });
  }
  let frame=0;
  const maxFrames=220;
  if(_confettiRAF)cancelAnimationFrame(_confettiRAF);
  function tick(){
    frame++;
    x.clearRect(0,0,cv.width,cv.height);
    let alive=false;
    parts.forEach(p=>{
      p.x+=p.vx;p.y+=p.vy;p.vy+=0.06;p.rot+=p.vr;
      if(frame>maxFrames-60)p.vy+=0.02; // settle
      if(p.y<cv.height+30)alive=true;
      x.save();
      x.translate(p.x,p.y);x.rotate(p.rot);
      x.fillStyle=p.col;
      const fade=frame>maxFrames-50?Math.max(0,(maxFrames-frame)/50):1;
      x.globalAlpha=fade;
      if(p.shape==='rect')x.fillRect(-p.sz/2,-p.sz/2,p.sz,p.sz*0.6);
      else{x.beginPath();x.arc(0,0,p.sz/2,0,Math.PI*2);x.fill();}
      x.restore();
    });
    if(alive&&frame<maxFrames){_confettiRAF=requestAnimationFrame(tick);}
    else{cv.style.display='none';x.clearRect(0,0,cv.width,cv.height);}
  }
  tick();
}

// ═══ MAGNETIC TILT ═══
function applyTilt(selector){
  document.querySelectorAll(selector).forEach(el=>{
    if(el._tiltBound)return;el._tiltBound=true;
    el.classList.add('tilt');
    el.addEventListener('mousemove',ev=>{
      const r=el.getBoundingClientRect();
      const px=(ev.clientX-r.left)/r.width-0.5;
      const py=(ev.clientY-r.top)/r.height-0.5;
      el.style.transform=`perspective(800px) rotateY(${px*6}deg) rotateX(${-py*6}deg) translateY(-3px)`;
    });
    el.addEventListener('mouseleave',()=>{el.style.transform='';});
  });
}

// ═══ COMMAND PALETTE (Cmd+K spotlight search) ═══
let _cmdkResults=[],_cmdkActive=0;
function openCmdK(){
  const ov=document.getElementById('cmdk-overlay');
  pokaziOverlay(ov);
  const inp=document.getElementById('cmdk-input');
  inp.value='';inp.focus();
  cmdkSearch('');
}
function closeCmdK(){
  skrijOverlay('cmdk-overlay');
}
function cmdkSearch(q){
  const res=document.getElementById('cmdk-results');
  q=(q||'').trim().toLowerCase();
  _cmdkResults=[];_cmdkActive=0;
  if(!P.length){res.innerHTML='<div class="cmdk-empty">Naloži ligo najprej</div>';return;}

  // Teams
  const teams=[...new Set(P.map(p=>p[F.team]))];
  teams.forEach(tm=>{
    if(!q||tm.toLowerCase().includes(q)){
      _cmdkResults.push({type:'team',name:tm,team:tm});
    }
  });
  // Players (merge by pid)
  const seen=new Set();
  getLeaguePlayers().forEach(p=>{
    if(seen.has(p[F.pid]))return;
    if(!q||p[F.name].toLowerCase().includes(q)){
      seen.add(p[F.pid]);
      _cmdkResults.push({type:'player',name:p[F.name],team:p[F.team],pid:p[F.pid],pts:(p[F.toc]/Math.max(p[F.T],1)).toFixed(1)});
    }
  });
  // Sort: exact-ish matches first, then by points for players
  _cmdkResults.sort((a,b)=>{
    const aStart=a.name.toLowerCase().startsWith(q)?0:1;
    const bStart=b.name.toLowerCase().startsWith(q)?0:1;
    if(aStart!==bStart)return aStart-bStart;
    return 0;
  });
  _cmdkResults=_cmdkResults.slice(0,40);

  if(!_cmdkResults.length){res.innerHTML='<div class="cmdk-empty">Ni zadetkov</div>';return;}
  renderCmdkResults();
}
function renderCmdkResults(){
  const res=document.getElementById('cmdk-results');
  res.innerHTML=_cmdkResults.map((r,i)=>{
    const tc=TEAM_COLORS[(r.team||'').split(' / ')[0]]||'#888';
    if(r.type==='team'){
      return `<div class="cmdk-item ${i===_cmdkActive?'active':''}" data-i="${i}" onclick="cmdkPick(${i})" onmouseenter="_cmdkActive=${i};renderCmdkResults()">
        <span class="cmdk-item-icon" style="background:${tc}22;padding:4px">${teamLogoHtml(r.name,22)}</span>
        <div><div class="cmdk-item-name" style="color:${tc}">${r.name}</div><div class="cmdk-item-sub">Ekipa</div></div>
        <span class="cmdk-item-tag">Profil ekipe</span>
      </div>`;
    }
    const ph=playerPhotoUrl(r.pid);
    const ini=r.name.split(' ').map(x=>x[0]).join('').slice(0,2);
    return `<div class="cmdk-item ${i===_cmdkActive?'active':''}" data-i="${i}" onclick="cmdkPick(${i})" onmouseenter="_cmdkActive=${i};renderCmdkResults()">
      ${ph?`<img src="${ph}" class="cmdk-item-icon" style="object-fit:cover;object-position:top center;padding:0" onerror="this.outerHTML='<span class=\'cmdk-item-icon\' style=\'background:${tc}22;color:${tc}\'>${ini}</span>'">`:`<span class="cmdk-item-icon" style="background:${tc}22;color:${tc};font-weight:700;font-size:.72rem">${ini}</span>`}
      <div><div class="cmdk-item-name">${r.name}</div><div class="cmdk-item-sub">${r.team} · ${r.pts} tč/tekmo</div></div>
      <span class="cmdk-item-tag">Igralec</span>
    </div>`;
  }).join('');
  // Scroll active into view
  const act=res.querySelector('.cmdk-item.active');
  if(act)act.scrollIntoView({block:'nearest'});
}
function cmdkKey(e){
  if(e.key==='ArrowDown'){e.preventDefault();_cmdkActive=Math.min(_cmdkActive+1,_cmdkResults.length-1);renderCmdkResults();}
  else if(e.key==='ArrowUp'){e.preventDefault();_cmdkActive=Math.max(_cmdkActive-1,0);renderCmdkResults();}
  else if(e.key==='Enter'){e.preventDefault();cmdkPick(_cmdkActive);}
  else if(e.key==='Escape'){closeCmdK();}
}
function cmdkPick(i){
  const r=_cmdkResults[i];
  if(!r)return;
  closeCmdK();
  if(r.type==='team'){showTeamProfile(r.team);}
  else{const pIdx=P.findIndex(x=>x[F.pid]===r.pid);if(pIdx>=0)showPlayer(pIdx);}
}
// Global keyboard shortcut
document.addEventListener('keydown',e=>{
  if(document.getElementById('ct-pop')?.open)return;
  if((e.metaKey||e.ctrlKey)&&e.key==='k'){e.preventDefault();openCmdK();}
});

// ═══ GLOBALNO ZAPIRANJE MODALOV (Escape + klik na ozadje) ═══
// Vsi modalni overlayi + njihova close funkcija. Centralizirano, da
// Escape in klik-na-ozadje delujeta enako povsod.
const _MODALS=[
  {id:'gloss-overlay',   close:'closeGlossary'},
  {id:'player-overlay',  close:'closePlayer'},
  {id:'team-overlay',    close:'closeTeamProfile'},
  {id:'match-overlay',   close:'closeMatch'},
  {id:'share-overlay',   close:'closeShare'},
  {id:'roundcard-overlay',close:'closeRoundCard'},
  {id:'cmdk-overlay',    close:'closeCmdK'},
  {id:'ml-modal',        close:'closeMlModal'}
];
function _topOpenModal(){
  // Zadnji v DOM redu, ki je viden = "najvišji" odprti modal
  for(let i=_MODALS.length-1;i>=0;i--){
    const el=document.getElementById(_MODALS[i].id);
    if(el){const d=getComputedStyle(el).display;if(d&&d!=='none')return _MODALS[i];}
  }
  // mobilni "Več" sheet
  const more=document.getElementById('mobile-more');
  if(more&&more.classList.contains('open'))return{id:'mobile-more',close:'closeMobileMore'};
  return null;
}
document.addEventListener('keydown',e=>{
  if(e.key!=='Escape'||document.getElementById('ct-pop')?.open)return;
  const m=_topOpenModal();
  if(m&&typeof window[m.close]==='function'){e.preventDefault();window[m.close]();}
});
// Klik na temno ozadje (ne na vsebino modala) zapre modal
_MODALS.forEach(({id,close})=>{
  const el=document.getElementById(id);
  if(!el)return;
  el.addEventListener('click',e=>{
    if(e.target===el&&typeof window[close]==='function')window[close]();
  });
});
// Dosleden scroll-lock tudi za share/roundcard (open nastavi, close počisti)
['closeShare','closeRoundCard'].forEach(fn=>{
  const orig=window[fn];
  if(typeof orig==='function')window[fn]=function(){orig.apply(this,arguments);document.body.style.overflow='';};
});

// ═══ FEATURED / NEXT MATCH ═══
let _fmatchTimer=null;
function renderFeaturedMatch(){
  const el=document.getElementById('featured-match');
  if(!el||!allMatches.length){if(el)el.innerHTML='';return;}
  const now=new Date();
  // Prefer: live match > next upcoming > most recent finished
  const live=allMatches.find(m=>m.status==='LIVE');
  const upcoming=allMatches.filter(m=>m.status!=='FINISHED'&&m.status!=='LIVE'&&new Date(m.dateTime)>now)
    .sort((a,b)=>new Date(a.dateTime)-new Date(b.dateTime))[0];
  const recent=allMatches.filter(m=>m.status==='FINISHED')
    .sort((a,b)=>new Date(b.dateTime)-new Date(a.dateTime))[0];
  const m=live||upcoming||recent;
  if(!m){el.innerHTML='';return;}

  const c1=TEAM_COLORS[m.firstTeamName]||'#f97316';
  const c2=TEAM_COLORS[m.secondTeamName]||'#3b82f6';
  const grad=`linear-gradient(135deg,${c1},${c2})`;
  const isLive=m.status==='LIVE';
  const isUpcoming=m===upcoming;
  const phaseName=m.competitions?.[0]?.competitionPhaseName||'';

  let centerHtml,label;
  if(isLive){
    label='<i class="live-pika"></i>V živo';
    centerHtml=`<div class="fmatch-score live-glow" style="padding:4px 10px;border-radius:10px">${m.firstTeamScore||0} : ${m.secondTeamScore||0}</div>`;
  }else if(isUpcoming){
    label='Naslednja tekma';
    centerHtml=`<div id="fmatch-countdown"><div class="fmatch-cd">—</div><div class="fmatch-cd-lbl">do začetka</div></div>`;
  }else{
    label='Zadnja tekma';
    const s1=m.firstTeamScore||0,s2=m.secondTeamScore||0;
    centerHtml=`<div class="fmatch-score"><span style="color:${s1>s2?'var(--text)':'var(--mut)'}">${s1}</span> <span style="color:var(--mut);font-size:1.6rem">:</span> <span style="color:${s2>s1?'var(--text)':'var(--mut)'}">${s2}</span></div>`;
  }

  const dt=new Date(m.dateTime);
  const dateStr=datumTekme(m.dateTime,{month:'long'});

  el.innerHTML=`<div class="fmatch" style="--fm-grad:${grad}" onclick="openMatch(${m.id})">
    <div class="fmatch-label">${label}</div>
    <div class="fmatch-teams">
      <div class="fmatch-team">
        <div style="display:flex;justify-content:center;margin-bottom:8px">${teamLogoHtml(m.firstTeamName,46)}</div>
        <div class="fmatch-tname">${m.firstTeamName}</div>
      </div>
      <div class="fmatch-vs">${centerHtml}</div>
      <div class="fmatch-team">
        <div style="display:flex;justify-content:center;margin-bottom:8px">${teamLogoHtml(m.secondTeamName,46)}</div>
        <div class="fmatch-tname">${m.secondTeamName}</div>
      </div>
    </div>
    <div class="fmatch-meta">${dateStr} · ${m.sportHallName||''}${phaseName?' · '+phaseName:''}</div>
  </div>`;

  // Countdown ticker for upcoming
  if(_fmatchTimer){clearInterval(_fmatchTimer);_fmatchTimer=null;}
  if(isUpcoming){
    const target=dt.getTime();
    const upd=()=>{
      const cd=document.getElementById('fmatch-countdown');
      if(!cd){if(_fmatchTimer)clearInterval(_fmatchTimer);return;}
      const diff=target-Date.now();
      if(diff<=0){cd.querySelector('.fmatch-cd').textContent='Začenja se';return;}
      const d=Math.floor(diff/864e5),h=Math.floor(diff%864e5/36e5),mi=Math.floor(diff%36e5/6e4);
      let txt = d>0 ? `${d}d ${h}h` : h>0 ? `${h}h ${mi}m` : `${mi}m`;
      cd.querySelector('.fmatch-cd').textContent=txt;
    };
    upd();_fmatchTimer=setInterval(upd,60000);
  }
}



// ═══ THEME TOGGLE ═══
function toggleTheme(){
  const root=document.documentElement;
  const cur=root.getAttribute('data-theme');
  const next=cur==='light'?'dark':'light';
  if(next==='dark')root.removeAttribute('data-theme');
  else root.setAttribute('data-theme','light');
  try{localStorage.setItem('skl-theme',next);}catch(e){}
  const btn=document.getElementById('theme-toggle');
  if(btn)btn.innerHTML=`<svg class="ic"><use href="#i-${next==='light'?'sonce':'luna'}"/></svg>`;
  toast(next==='light'?'Svetla tema':'Temna tema', next==='light'?'☀️':'🌙');
}
function initTheme(){
  let saved='dark';
  try{saved=localStorage.getItem('skl-theme')||'dark';}catch(e){}
  if(saved==='light'){
    document.documentElement.setAttribute('data-theme','light');
    const btn=document.getElementById('theme-toggle');
    if(btn)btn.innerHTML='<svg class="ic"><use href="#i-sonce"/></svg>';
  }
}


// ═══════════════════════════════════════════════════
// FEATURED STRIP + HERO CARDS (premium visual leaders)
// ═══════════════════════════════════════════════════
function _lpAvg(p,fi){return p[fi]/Math.max(p[F.T],1);}
function _lpReb(p){return p[F.nap]+p[F.obr];}

function buildTicker(){
  const bar=document.getElementById('live-ticker-bar');
  const track=document.getElementById('ticker-track');
  if(!bar||!track||!P.length)return;
  const LPa=getLeaguePlayers().filter(p=>p[F.T]>=3);
  if(!LPa.length){bar.style.display='none';return;}
  const best=(fn)=>[...LPa].sort((a,b)=>fn(b)-fn(a))[0];
  const items=[];
  const isLiga3 = currentLeague==='liga3'; // 3. SKL: only reliable points & threes

  // Points leader — reliable in all leagues
  const ptsL=best(p=>p[F.toc]/p[F.T]);
  items.push(`<b>${ptsL[F.name]}</b> vodi v točkah — ${(ptsL[F.toc]/ptsL[F.T]).toFixed(1)}/tekmo`);

  // Threes — reliable in all leagues
  const trojkeL=best(p=>p[F.fg3m]);
  items.push(`<b>${trojkeL[F.name]}</b> — ${trojkeL[F.fg3m]} trojk skupaj`);

  if(!isLiga3){
    // Advanced stats only for 1./2. SKL where data is complete
    const rebL=best(p=>(p[F.nap]+p[F.obr])/p[F.T]);
    items.push(`<b>${rebL[F.name]}</b> kralj skokov — ${((rebL[F.nap]+rebL[F.obr])/rebL[F.T]).toFixed(1)}/tekmo`);
    const astL=best(p=>p[F.pod]/p[F.T]);
    items.push(`<b>${astL[F.name]}</b> največ asistenc — ${(astL[F.pod]/astL[F.T]).toFixed(1)}/tekmo`);
    const efeL=best(p=>p[F.efe]/p[F.T]);
    items.push(`<b>${efeL[F.name]}</b> najvišji EFE — ${(efeL[F.efe]/efeL[F.T]).toFixed(1)}`);
  } else {
    // 3. SKL: lean on points-based & team-level stats instead
    const pts2L=[...LPa].sort((a,b)=>(b[F.toc]/b[F.T])-(a[F.toc]/a[F.T]))[1];
    if(pts2L)items.push(`<b>${pts2L[F.name]}</b> — ${(pts2L[F.toc]/pts2L[F.T]).toFixed(1)} točk/tekmo`);
    const threeTotL=[...LPa].sort((a,b)=>b[F.fg3m]-a[F.fg3m])[1];
    if(threeTotL)items.push(`<b>${threeTotL[F.name]}</b> — ${threeTotL[F.fg3m]} trojk`);
    // Team with most points scored (from match results)
    const teamPts={};
    allMatches.filter(m=>m.status==='FINISHED').forEach(m=>{
      teamPts[m.firstTeamName]=(teamPts[m.firstTeamName]||0)+(m.firstTeamScore||0);
      teamPts[m.secondTeamName]=(teamPts[m.secondTeamName]||0)+(m.secondTeamScore||0);
    });
    const topTeam=Object.entries(teamPts).sort((a,b)=>b[1]-a[1])[0];
    if(topTeam)items.push(`<b>${topTeam[0]}</b> — najbolj napadalna ekipa (${topTeam[1]} točk)`);
  }

  // Single-game high score — reliable everywhere
  let topGamePts=0,topGameName='';
  Object.values(matchStatsCache).forEach(md=>{
    if(!md)return;
    [md.firstTeam,md.secondTeam].forEach(side=>{
      (side?.playerStats||[]).forEach(ps=>{
        if((ps.points||0)>topGamePts){topGamePts=ps.points;topGameName=(ps.matchTeamPlayerFirstname||'').trim()+' '+(ps.matchTeamPlayerLastname||'').trim();}
      });
    });
  });
  if(topGamePts>0)items.push(`Rekord tekme — <b>${topGameName}</b> ${topGamePts} točk`);

  // ELO leader — reliable everywhere
  try{
    const {ratings}=computeElo();
    const eloTop=Object.entries(ratings).sort((a,b)=>b[1]-a[1])[0];
    if(eloTop)items.push(`<b>${eloTop[0]}</b> najmočnejša ekipa — ELO ${eloTop[1]}`);
  }catch(e){}

  const itemHtml=items.map(t=>`<span class="ticker-item"><span class="ticker-dot"></span>${t}</span>`).join('');
  track.innerHTML=itemHtml+itemHtml;
  bar.style.display='block';
}

function renderSpotlight(){
  const el=document.getElementById('liga-spotlight');
  if(!el||!P.length)return;
  // Igralec sezone mora odigrati VEČINO sezone (ne le končnico).
  // Prag = 60% najvišjega števila tekem med igralci (zajame redni del + nekaj končnice).
  const allLP=getLeaguePlayers();
  const maxGames=Math.max(...allLP.map(p=>p[F.T]),1);
  const minGames=Math.max(Math.ceil(maxGames*0.6),8);
  let LPa=allLP.filter(p=>p[F.T]>=minGames);
  // Fallback če premalo kvalificiranih (manjša liga): spusti na polovico maxa
  if(LPa.length<3)LPa=allLP.filter(p=>p[F.T]>=Math.max(Math.ceil(maxGames*0.5),5));
  if(!LPa.length){el.innerHTML='';return;}
  // MVP-style score to pick player of the season
  const isLiga3=currentLeague==='liga3';
  const score=calcMvpScore;   // isti izbor kot MVP (Game Score x uspeh ekipe)
  const best=[...LPa].sort((a,b)=>score(b)-score(a))[0];
  const t=Math.max(best[F.T],1);
  const tc=TEAM_COLORS[(best[F.team]||'').split(' / ')[0]]||'#f97316';
  const grad=`linear-gradient(135deg,${tc},${_shade(tc,-50)})`;
  const pIdx=P.findIndex(x=>x[F.pid]===best[F.pid]);
  const stats=isLiga3?[
    {v:(best[F.toc]/t).toFixed(1),l:'Točk/tekmo'},
    {v:(best[F.fg3m]/t).toFixed(1),l:'Trojk/tekmo'},
    {v:best[F.toc],l:'Točk skupaj'},
    {v:best[F.T],l:'Tekem'},
  ]:[
    {v:(best[F.toc]/t).toFixed(1),l:'Točk'},
    {v:((best[F.nap]+best[F.obr])/t).toFixed(1),l:'Skokov'},
    {v:(best[F.pod]/t).toFixed(1),l:'Asist.'},
    {v:(best[F.efe]/t).toFixed(1),l:'EFE'},
  ];
  el.innerHTML=`<div class="spotlight" style="--sl-grad:${grad}" onclick="showPlayer(${pIdx})">
    <div class="spotlight-badge">Igralec sezone</div>
    <div class="spotlight-body">
      <div style="display:flex;align-items:center;gap:14px">
        ${(()=>{const ph=playerPhotoUrl(best[F.pid]);const ini=best[F.name].split(' ').map(x=>x[0]).join('').slice(0,2);
          return `<div class="pp-photo-wrap" style="width:64px;height:64px">${ph?`<img src="${ph}" class="pp-photo" style="width:64px;height:64px" onerror="_ppPhotoErr(this,'${ini}',64)">`:`<div class="pp-photo-fallback" style="width:64px;height:64px">${ini}</div>`}<span class="pp-photo-logo">${teamLogoHtml(best[F.team],22)}</span></div>`;})()}
        <div>
          <div class="spotlight-name">${best[F.name]}</div>
          <div class="spotlight-team">${best[F.team]} · ${nTekem(best[F.T])}</div>
        </div>
      </div>
      <div class="spotlight-stats">
        ${stats.map((s,si)=>`<div class="spotlight-stat"><div class="v${si===0?' shine':''}">${s.v}</div><div class="l">${s.l}</div></div>`).join('')}
      </div>
    </div>
  </div>`;
}

function renderLigaFeatured(){
  const strip=document.getElementById('liga-featured');
  const cards=document.getElementById('liga-herocards');
  if(!strip||!cards||!P.length)return;
  const LPa=getLeaguePlayers().filter(p=>p[F.T]>=Math.min(lMin,3));
  if(!LPa.length){strip.innerHTML='';cards.innerHTML='';return;}

  const bestAvg=(fn)=>[...LPa].sort((a,b)=>fn(b)-fn(a))[0];
  const ptsL=bestAvg(p=>_lpAvg(p,F.toc));
  const rebL=bestAvg(p=>_lpReb(p)/Math.max(p[F.T],1));
  const astL=bestAvg(p=>_lpAvg(p,F.pod));
  const efeL=bestAvg(p=>_lpAvg(p,F.efe));
  const trojkeL=bestAvg(p=>_lpAvg(p,F.fg3m));

  // Featured strip — 5 quick stats with count-up
  const fstats=[
    {lbl:'NAJVEČ TOČK',v:_lpAvg(ptsL,F.toc),dec:1,name:ptsL[F.name],t:ptsL[F.T],color:'#f97316'},
    {lbl:'NAJVEČ SKOKOV',v:_lpReb(rebL)/Math.max(rebL[F.T],1),dec:1,name:rebL[F.name],t:rebL[F.T],color:'#3b82f6'},
    {lbl:'NAJVEČ ASIST.',v:_lpAvg(astL,F.pod),dec:1,name:astL[F.name],t:astL[F.T],color:'#10b981'},
    {lbl:'NAJVEČ TROJK',v:_lpAvg(trojkeL,F.fg3m),dec:1,name:trojkeL[F.name],t:trojkeL[F.T],color:'#a855f7'},
    {lbl:'NAJVIŠJI EFE',v:_lpAvg(efeL,F.efe),dec:1,name:efeL[F.name],t:efeL[F.T],color:'#22c55e'},
  ];
  strip.innerHTML=fstats.map(s=>`
    <div class="fstat" style="--fs-color:${s.color}">
      <div class="fstat-lbl">${s.lbl}</div>
      <div class="fstat-val" data-count="${s.v}" data-dec="${s.dec}">0</div>
      <div class="fstat-name">${s.name}</div>
      <div style="font-size:.6875rem;color:var(--mut);font-family:var(--fm)">${izTekem(s.t)}</div>
    </div>`).join('');

  // Hero cards — top 3 scorers as big visual cards
  const top3=[...LPa].sort((a,b)=>_lpAvg(b,F.toc)-_lpAvg(a,F.toc)).slice(0,3);
  const gradients=[
    'linear-gradient(135deg,#f97316,#c2410c)',
    'linear-gradient(135deg,#3b82f6,#1e40af)',
    'linear-gradient(135deg,#a855f7,#7e22ce)'
  ];
  cards.innerHTML=top3.map((p,i)=>{
    const tc=TEAM_COLORS[(p[F.team]||'').split(' / ')[0]]||'#888';
    const grad=`linear-gradient(135deg,${tc},${_shade(tc,-35)})`;
    const log=playerGameLog[p[F.pid]]||[];
    const last6=log.slice(-6);
    const maxE=Math.max(...last6.map(g=>g.efe),1);
    const spark=last6.map(g=>`<span style="height:${Math.max(8,Math.round(Math.max(g.efe,0)/maxE*100))}%"></span>`).join('');
    const pIdx=P.findIndex(x=>x[F.pid]===p[F.pid]);
    const logoUrl=teamLogoUrl((p[F.team]||'').split(' / ')[0]);
    const photoUrl=playerPhotoUrl(p[F.pid]);
    return `<div class="hcard" style="--hc-grad:${grad}" onclick="showPlayer(${pIdx})">
      ${photoUrl?`<img src="${photoUrl}" alt="" loading="lazy" class="hcard-photo" onerror="this.style.display='none'">`:(logoUrl?`<img src="${logoUrl}" alt="" loading="lazy" style="position:absolute;right:14px;bottom:14px;width:42px;height:42px;object-fit:contain;opacity:.32;z-index:1" onerror="this.style.display='none'">`:'')}
      <div class="hcard-rank">${i+1}</div>
      <div class="hcard-cat">Najboljši strelec #${i+1}</div>
      <div>
        <div class="hcard-val"><span data-count="${_lpAvg(p,F.toc)}" data-dec="1">0</span><small>PTS/tm</small></div>
        <div class="hcard-name">${p[F.name]}</div>
        <div class="hcard-team">${p[F.team]} · ${nTekem(p[F.T])}</div>
        <div class="hcard-spark">${spark}</div>
      </div>
      <div class="hcard-share" onclick="event.stopPropagation();openShareCard(${pIdx})" title="Deli kartico">
        <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="#fff" stroke-width="2"><path d="M4 12v8a2 2 0 002 2h12a2 2 0 002-2v-8M16 6l-4-4-4 4M12 2v14"/></svg>
      </div>
    </div>`;
  }).join('');

  // Trigger animations
  requestAnimationFrame(()=>{
    activateCounters(strip);
    activateCounters(cards);
    staggerReveal(cards,'.hcard');
  });
}

// Darken/lighten a hex color by pct (-100..100)
function _shade(hex,pct){
  hex=hex.replace('#','');
  if(hex.length===3)hex=hex.split('').map(x=>x+x).join('');
  let r=parseInt(hex.slice(0,2),16),g=parseInt(hex.slice(2,4),16),b=parseInt(hex.slice(4,6),16);
  const f=pct<0?0:255,t=Math.abs(pct)/100;
  r=Math.round((f-r)*t)+r;g=Math.round((f-g)*t)+g;b=Math.round((f-b)*t)+b;
  return '#'+[r,g,b].map(x=>Math.max(0,Math.min(255,x)).toString(16).padStart(2,'0')).join('');
}

function renderLeaders(){
  if(!P.length){
    document.getElementById('sk-leaders').innerHTML='';
    for(const id of ['liga-spotlight','liga-featured','liga-herocards'])document.getElementById(id).replaceChildren();
    document.getElementById('ldrs-grid').innerHTML='<div class="empty" style="grid-column:1/-1">Za izbrano fazo še ni statistike.</div>';
    return;
  }
  // Izbrani prag (5+/10+/15+) na zacetku sezone ni dosegljiv — po treh kolih
  // ima vsak najvec 3 tekme in vseh 15 kategorij je bilo praznih, v vseh ligah.
  // Dokler nihce ne doseze praga, vzamemo polovico najvec odigranih in to povemo.
  const _maxT=Math.max(0,...getLeaguePlayers().map(p=>p[F.T]||0));
  const minT=_maxT>=lMin?lMin:Math.max(1,Math.ceil(_maxT/2));
  SKL.leaders(minT);
  const _tekmami=n=>n===1?'1 tekmo':n===2?'2 tekmama':n+' tekmami';
  const opomba=minT<lMin
    ? `<div style="grid-column:1/-1;font-size:.78rem;color:var(--sub);font-family:var(--fm);padding:2px 2px 6px">Začetek sezone: prag ${lMin}+ tekem še ni dosegljiv, zato so upoštevani igralci z vsaj ${_tekmami(minT)}.</div>`
    : '';
  // 3. SKL: zapisnik ima samo tocke, zadete mete in proste mete. Ostale
  // kategorije so imele vse vrednosti 0 in za "vodilnega" prvega igralca na
  // seznamu (0,0 skoka), TS% pa je delil samo s prostimi meti (250,9 %).
  const polna=leagueHasFullStats();
  const kategorije=polna?LEADER_CATS:LEADER_CATS.filter(c=>c.k==='toc'||c.k==='fgpct');
  const opomba3=polna?'':`<div style="grid-column:1/-1;font-size:.78rem;color:var(--sub);font-family:var(--fm);padding:2px 2px 6px">V zapisnik ${getLg().short||'te lige'} se vpisujejo le točke in meti — skokov, podaj, ukradenih žog in poskusov iz igre ni.</div>`;
  const html=opomba+opomba3+kategorije.map(cat=>{
    let entries=getLeaguePlayers().filter(p=>p[F.T]>=minT);
    let vals;
    if(cat.pct){
      const minPG={min2T,min3T,minPM}[cat.minKey]||0;
      entries=entries.filter(p=>p[F.T]>0&&cat.a(p)/p[F.T]>=minPG);
      vals=entries.map(p=>({p,v:pct(cat.m(p),cat.a(p))}));
    }else if(cat.ts){
      entries=entries.filter(p=>{const fga=p[F.fg2a]+p[F.fg3a];return fga+p[F.fta]>=20;});
      vals=entries.map(p=>{const fga=p[F.fg2a]+p[F.fg3a],denom=2*(fga+0.44*p[F.fta]);return{p,v:denom>0?Math.round(p[F.toc]/denom*1000)/10:0};});
    }else if(cat.at){
      entries=entries.filter(p=>p[F.izg]>=5);
      vals=entries.map(p=>({p,v:Math.round(p[F.pod]/p[F.izg]*100)/100}));
    }else if(cat.usg){
      entries=entries.filter(p=>p[F.MIN]>=10);
      vals=entries.map(p=>{const tm=getTmAgg(p[F.team].split(' / ')[0]),tmMP=tm.T*5*40,fga=p[F.fg2a]+p[F.fg3a];const v=((fga+0.44*p[F.fta]+p[F.izg])*tmMP/5)/(p[F.MIN]*(tm.fga+0.44*tm.fta+tm.izg));return{p,v:Math.round(v*1000)/10};});
    }else if(cat.per){
      entries=entries.filter(p=>perOf(p)!==null);
      vals=entries.map(p=>({p,v:perOf(p)}));
    }else{
      const calc=cat.calc||(p=>p[cat.fi]);
      vals=entries.map(p=>({p,v:lMode==='avg'?calc(p)/p[F.T]:calc(p)}));
    }
    // Nicla v stevni kategoriji ni vodstvo: brez tega je bil "prvi" kar prvi
    // igralec na seznamu.
    vals=vals.filter(x=>x.v!==null&&isFinite(x.v)&&(cat.pct||cat.ts||cat.per||cat.at||x.v!==0));
    vals.sort((a,b)=>b.v-a.v);
    const top=vals.slice(0,10);
    const rankCls=r=>r===0?'g':r===1?'s':r===2?'b':'';
    const filterNote=cat.pct?'<span style="font-size:.6875rem;color:var(--mut);margin-left:auto;font-family:var(--fm)">'+({min2T,min3T,minPM})[cat.minKey]+'/tm</span>':cat.ts?'<span style="font-size:.6875rem;color:var(--mut);margin-left:auto;font-family:var(--fm)">min 20 psk</span>':cat.at?'<span style="font-size:.6875rem;color:var(--mut);margin-left:auto;font-family:var(--fm)">min 5 izg</span>':cat.usg?'<span style="font-size:.6875rem;color:var(--mut);margin-left:auto;font-family:var(--fm)">min 10 min</span>':cat.per?'<span style="font-size:.6875rem;color:var(--mut);margin-left:auto;font-family:var(--fm)">10+ min/tm · povp. 15</span>':'';
    const rows=top.map((e,r)=>{
      const p=e.p;
      let shotInfo='';
      if(cat.pct){const m=cat.m(p),a=cat.a(p),t=p[F.T];shotInfo=lMode==='avg'?fmt(m/t,1)+'/'+fmt(a/t,1)+'/tm':m+'/'+a;}
      else if(cat.ts){const fga=p[F.fg2a]+p[F.fg3a];shotInfo=(fga+p[F.fta])+' psk';}
      else if(cat.at){shotInfo=p[F.pod]+' pod / '+p[F.izg]+' izg';}
      else if(cat.usg){shotInfo=fmt(p[F.MIN]/p[F.T],1)+' min/tm';}
      else if(cat.per){shotInfo=fmt(p[F.MIN]/p[F.T],1)+' min/tm';}
      const tc=TEAM_COLORS[p[F.team].split(' / ')[0]]||'#888';
      const ts2=TEAM_SHORT[p[F.team].split(' / ')[0]]||p[F.team];
      return `<div class="lr2">
        <div class="lrk ${rankCls(r)}">${r+1}</div>
        <div class="lri">
          <div class="lrn">${p[F.name]}</div>
          <div class="lrtm" style="color:${tc}">${ts2}</div>
        </div>
        <div style="text-align:right;flex-shrink:0">
          <div class="lrv" style="color:${cat.color}">${cat.pct||cat.ts||cat.usg?fmt(e.v,1)+'%':cat.at||cat.per?fmt(e.v,1):fmt(e.v,lMode==='avg'?1:0)}</div>
          ${shotInfo?`<div class="lrv-sub">${shotInfo}</div>`:''}
        </div>
      </div>`;
    }).join('');
    return `<div class="lc"><div class="lch"><span class="lct" style="color:${cat.color}">${cat.lbl}</span>${filterNote}</div><div class="lcb">${rows||'<div class="empty">—</div>'}</div></div>`;
  }).join('');
  document.getElementById('ldrs-grid').innerHTML=html;
  renderSpotlight();
  renderLigaFeatured();
  requestAnimationFrame(()=>staggerReveal(document.getElementById('ldrs-grid'),'.lc'));
}

// ═══════════════════════════════════════════════════
// AGE ANALYSIS
// ═══════════════════════════════════════════════════
function renderAge(){
  const ageSel = document.getElementById('age-team-filter');
  // Populate with current league teams
  if(ageSel){
    const currentTeams = [...new Set(P.map(p=>p[F.team]))].sort();
    const existing = [...ageSel.options].map(o=>o.value).filter(Boolean);
    if(JSON.stringify(existing.sort()) !== JSON.stringify([...currentTeams].sort())){
      ageSel.innerHTML = '<option value="">Vse ekipe</option>';
      currentTeams.forEach(t=>{const o=document.createElement('option');o.value=o.textContent=t;ageSel.appendChild(o);});
    }
  }
  const teamFilter = ageSel?.value || '';
  const wrap = document.getElementById('age-wrap');
  if(!wrap) return;

  const currentYear = new Date().getFullYear();
  const AGE_COLORS_MAP = {'U18':'#818cf8','19–21':'#60a5fa','22–25':'#34d399','26–30':'#facc15','31–35':'#f97316','35+':'#f87171'};

  // Filter players by phase
  function filterByPhase(players){
    if(agePhase==='all') return players;
    return players.filter(p=>{
      const log = playerGameLog[p[F.pid]];
      if(!log) return false;
      const phGames = log.filter(g=>{
        const m = allMatches.find(x=>x.id===g.matchId);
        const ph = m?.competitions?.[0]?.competitionPhaseName||'';
        if(agePhase==='rd') return ph==='Redni del'||ph==='';
        return ['Četrtfinale','Polfinale','Finale','Osmina finala','Liga za obstanek'].includes(ph);
      });
      return phGames.length > 0;
    });
  }

  function vertBarChart(title, data){
    const maxV = Math.max(...data.map(d=>d.value), 1);
    const n=data.length, VW=600, VH=160, pad=40;
    const slotW=(VW-pad*2)/n;
    const barW=slotW*0.5;
    const bars = data.map((d,i)=>{
      const bh = Math.round((d.value/maxV)*100);
      const x = pad + i*slotW + slotW/2 - barW/2;
      const color = AGE_COLORS_MAP[d.group]||'var(--acc)';
      return '<rect x="'+x+'" y="'+(VH-30-bh)+'" width="'+barW+'" height="'+bh+'" fill="'+color+'" rx="4"/>'
        +'<text x="'+(x+barW/2)+'" y="'+(VH-32-bh)+'" text-anchor="middle" fill="#ddd" font-size="13" font-weight="600">'+d.label+'</text>'
        +'<text x="'+(x+barW/2)+'" y="'+(VH-10)+'" text-anchor="middle" fill="'+color+'" font-size="12" font-weight="600">'+d.group+'</text>';
    }).join('');
    return '<div style="background:var(--card);border:1px solid var(--border);border-radius:12px;padding:18px 16px 12px;margin-bottom:14px">'
      +'<div style="font-family:var(--fh);font-size:.72rem;font-weight:700;letter-spacing:.06em;color:var(--sub);margin-bottom:14px">'+title+'</div>'
      +'<svg viewBox="0 0 '+VW+' '+VH+'" style="width:100%;display:block">'+bars+'</svg>'
      +'</div>';
  }

  function summaryTable(data){
    const rows = AGE_GROUPS.map(g=>{
      const d = data[g];
      const color = AGE_COLORS_MAP[g]||'#888';
      return `<tr>
        <td style="color:${color};font-weight:700">${g}</td>
        <td>${d.players.length}</td>
        <td>${Math.round(d.min).toLocaleString()}</td>
        <td>${Math.round(d.toc).toLocaleString()}</td>
        <td style="color:var(--green)">${d.players.length?(d.efe/d.players.length).toFixed(1):'—'}</td>
      </tr>`;
    }).join('');
    return `<div style="background:var(--card);border:1px solid var(--border);border-radius:12px;padding:14px;overflow-x:auto">
      <div style="font-family:var(--fh);font-size:.72rem;font-weight:700;letter-spacing:.06em;color:var(--sub);margin-bottom:10px">PREGLED PO SKUPINAH</div>
      <table class="standings-table" style="font-size:.75rem">
        <thead><tr>
          <th style="text-align:left">SKUPINA</th><th>IGRALCEV</th>
          <th>SKUPAJ MIN</th><th>SKUPAJ TOČ</th><th style="color:var(--green)">AVG EFE</th>
        </tr></thead>
        <tbody>${rows}</tbody>
      </table>
    </div>`;
  }

  function buildAgeData(players){
    const d={};
    AGE_GROUPS.forEach(g=>{d[g]={players:[],min:0,toc:0,efe:0}});
    players.forEach(p=>{
      const g=ageGroup(p[F.born]);
      if(d[g]&&!d[g].players.find(x=>x[F.name]===p[F.name]&&x[F.born]===p[F.born])){
        d[g].players.push(p);d[g].min+=p[F.MIN];d[g].toc+=p[F.toc];d[g].efe+=p[F.efe];
      }
    });
    return d;
  }

  function renderAgeGrid(players, updateHeader){
    const d = buildAgeData(players);
    const withAge = players.filter(p=>p[F.born]>1950);
    const avgAge = withAge.length
      ? (withAge.reduce((s,p)=>s+(currentYear-p[F.born]),0)/withAge.length).toFixed(1) : '—';

    if(updateHeader){
      const hdr = document.getElementById('age-header-stats');
      if(hdr) hdr.innerHTML = `
        <div class="ts"><div class="tsv" style="color:var(--acc)">${avgAge}</div><div class="tsl">Povp. starost</div></div>
        <div class="ts"><div class="tsv">${withAge.length}</div><div class="tsl">Igralcev skupaj</div></div>`;
    }

    const minData = AGE_GROUPS.map(g=>({group:g,value:d[g].min,label:Math.round(d[g].min).toLocaleString()}));
    const tocData = AGE_GROUPS.map(g=>({group:g,value:d[g].toc,label:Math.round(d[g].toc).toLocaleString()}));
    const plData  = AGE_GROUPS.map(g=>({group:g,value:d[g].players.length,label:String(d[g].players.length)}));

    return vertBarChart('SKUPNE MINUTE PO STAROSTNI SKUPINI',minData)
      + vertBarChart('SKUPAJ TOČKE PO SKUPINI',tocData)
      + vertBarChart('ŠTEVILO IGRALCEV',plData)
      + '<div style="margin-bottom:14px">'+summaryTable(d)+'</div>';
  }

  // === TEAM FILTER SELECTED ===
  if(teamFilter){
    const tc = TEAM_COLORS[teamFilter]||'var(--acc)';
    let teamPlayers = P.filter(p=>p[F.team]===teamFilter);
    // Phase filter
    const teamWithAge = teamPlayers.filter(p=>p[F.born]>1950).sort((a,b)=>a[F.born]-b[F.born]);
    const teamAvgAge = teamWithAge.length
      ? (teamWithAge.reduce((s,p)=>s+(currentYear-p[F.born]),0)/teamWithAge.length).toFixed(1) : '—';

    // Update header
    const hdr = document.getElementById('age-header-stats');
    if(hdr) hdr.innerHTML = `
      <div class="ts"><div class="tsv" style="color:${tc}">${teamAvgAge}</div><div class="tsl">Povp. starost</div></div>
      <div class="ts"><div class="tsv">${teamWithAge.length}</div><div class="tsl">Igralcev</div></div>`;

    const playerRows = teamWithAge.map(p=>{
      const pi=P.indexOf(p);
      return `<tr onclick="showPlayer(${pi})" style="cursor:pointer">
        <td style="font-weight:600">${p[F.name]}</td>
        <td style="color:var(--mut)">${p[F.born]}</td>
        <td style="color:${tc};font-weight:600">${currentYear-p[F.born]} let</td>
        <td>${(p[F.toc]/Math.max(p[F.T],1)).toFixed(1)}</td>
        <td style="color:var(--mut)">${(p[F.MIN]/Math.max(p[F.T],1)).toFixed(0)}'</td>
      </tr>`;
    }).join('');

    wrap.innerHTML = `
      ${renderAgeGrid(teamPlayers, false)}
      <div style="overflow-x:auto;border-radius:12px;border:1px solid var(--border);margin-top:14px">
        <div style="font-family:var(--fh);font-size:.72rem;font-weight:700;letter-spacing:.06em;color:var(--sub);padding:12px 14px 8px">IGRALCI</div>
        <table class="standings-table" style="font-size:.78rem">
          <thead><tr>
            <th style="text-align:left">IGRALEC</th><th>LETO</th>
            <th style="color:${tc}">STAROST</th><th>PTS/TM</th><th>MIN/TM</th>
          </tr></thead>
          <tbody>${playerRows}</tbody>
        </table>
      </div>`;
    return;
  }

  // === ALL TEAMS (liga view) ===
  const ligaPlayers = getLeaguePlayers();
  // Najmlajši / najstarejši (z vsaj 3 tekmami za relevantnost)
  const relevant = ligaPlayers.filter(p=>p[F.born]>1950 && p[F.T]>=3);
  const sorted = [...relevant].sort((a,b)=>b[F.born]-a[F.born]);
  const youngest = sorted[0], oldest = sorted[sorted.length-1];
  const ageCard=(p,label,color)=>{
    if(!p)return '';
    const age=currentYear-p[F.born];
    const pIdx=P.findIndex(z=>z[F.pid]===p[F.pid]);
    const ph=playerPhotoUrl(p[F.pid]);const ini=p[F.name].split(' ').map(w=>w[0]).join('').slice(0,2);
    const av=ph?`<img src="${ph}" class="rec-avatar" style="width:44px;height:50px" onerror="this.outerHTML='<span class=&quot;rec-avatar-fb&quot; style=&quot;width:44px;height:50px;background:${color}33;color:${color}&quot;>${ini}</span>'">`:`<span class="rec-avatar-fb" style="width:44px;height:50px;background:${color}33;color:${color}">${ini}</span>`;
    return `<div style="background:var(--card);border:1px solid var(--border);border-left:1px solid var(--border);border-radius:14px;padding:16px;display:flex;align-items:center;gap:14px;cursor:pointer" onclick="showPlayer(${pIdx})">
      ${av}
      <div style="flex:1"><div style="font-size:.6875rem;color:${color};font-family:var(--fm);letter-spacing:.08em;text-transform:uppercase;font-weight:700">${label}</div>
      <div style="font-weight:700;font-size:1rem;margin-top:3px">${p[F.name]}</div>
      <div style="font-size:.72rem;color:var(--mut)">${p[F.team]} · ${p[F.born]}</div></div>
      <div style="text-align:center"><div style="font-family:var(--fs);font-size:2rem;font-weight:800;color:${color};line-height:1">${age}</div><div style="font-size:.6875rem;color:var(--mut)">let</div></div>
    </div>`;
  };
  const highlights = `<div class="age-extremes" style="display:grid;grid-template-columns:1fr 1fr;gap:12px;margin-bottom:20px">
    ${ageCard(youngest,'Najmlajši',' #34d399')}
    ${ageCard(oldest,'Najstarejši','#f97316')}
  </div>`;
  wrap.innerHTML = highlights + renderAgeGrid(ligaPlayers, true);
}

// ═══════════════════════════════════════════════════
// SEARCH & COMPARE
// ═══════════════════════════════════════════════════
// LP = cached league players array (same as getLeaguePlayers())
function getLP(){ return getLeaguePlayers(); }
let LP = [];

function showPlayerLP(lpIdx){
  const p = LP[lpIdx];
  if(!p) return;
  // Find in P array — try by pid first, then name+born
  let pIdx = P.findIndex(x => x[F.pid] && x[F.pid] === p[F.pid]);
  if(pIdx < 0) pIdx = P.findIndex(x => x[F.name] === p[F.name] && x[F.born] === p[F.born]);
  if(pIdx >= 0) showPlayer(pIdx);
  else { window._ppPlayer = p; showPlayerDirect(p); }
}

function showPlayerDirect(p){
  // Show profile for merged player (multi-team)
  showPlayer(P.findIndex(x => x[F.name] === p[F.name]));
}

function selectPlayer2LP(lpIdx){
  const p = LP[lpIdx];
  if(!p) return;
  if(selectedPlayers.includes(p)){selectedPlayers=selectedPlayers.filter(s=>s!==p);}
  else{if(selectedPlayers.length>=2)selectedPlayers.shift();selectedPlayers.push(p);}
  doSearch();
}

function doSearch(){
  if(!P.length)return;
  const q=(document.getElementById('srch')?.value||'').toLowerCase();
  const tm=document.getElementById('srch-team')?.value||'';
  const minPts=parseFloat(document.getElementById('srch-pts')?.value)||0;
  const minReb=parseFloat(document.getElementById('srch-reb')?.value)||0;
  const minAst=parseFloat(document.getElementById('srch-ast')?.value)||0;
  const minEfe=parseFloat(document.getElementById('srch-efe')?.value)||0;
  const minGames=parseInt(document.getElementById('srch-games')?.value)||1;
  LP = getLeaguePlayers();
  let res=LP;
  if(q)res=res.filter(p=>p[F.name].toLowerCase().includes(q)||p[F.team].toLowerCase().includes(q));
  if(tm)res=res.filter(p=>p[F.team].includes(tm));
  if(minGames>1)res=res.filter(p=>p[F.T]>=minGames);
  if(minPts>0)res=res.filter(p=>p[F.toc]/Math.max(p[F.T],1)>=minPts);
  if(minReb>0)res=res.filter(p=>(p[F.nap]+p[F.obr])/Math.max(p[F.T],1)>=minReb);
  if(minAst>0)res=res.filter(p=>p[F.pod]/Math.max(p[F.T],1)>=minAst);
  if(minEfe>0)res=res.filter(p=>p[F.efe]/Math.max(p[F.T],1)>=minEfe);
  res.sort((a,b)=>b[F.toc]/Math.max(b[F.T],1)-a[F.toc]/Math.max(a[F.T],1));

  const cnt=document.getElementById('srch-count');
  if(cnt)cnt.textContent=res.length?`${res.length} rezultatov`:'';

  const html=res.slice(0,40).map((p,i)=>{
    const lpIdx=LP.indexOf(p);
    const color=TEAM_COLORS[p[F.team].split(' / ')[0]]||'#f97316';
    const t=Math.max(p[F.T],1);
    return `<div class="scard" onclick="showPlayerLP(${lpIdx})" style="--sc-c:${color}">
      <div class="scard-rank">${i+1}</div>
      <div class="scard-head">
        ${(()=>{const ph=playerPhotoUrl(p[F.pid]);const ini=p[F.name].split(' ').map(x=>x[0]).join('').slice(0,2);
          return ph?`<img src="${ph}" class="scard-photo" alt="" onerror="this.outerHTML='<div class=\'scard-photo-fb\' style=\'background:${color}33;color:${color}\'>${ini}</div>'">`:`<div class="scard-photo-fb" style="background:${color}33;color:${color}">${ini}</div>`;})()}
        <div>
          <div class="scard-name">${p[F.name]}</div>
          <div class="scard-team" style="color:${color}">${p[F.team]} · ${nTekem(p[F.T])}</div>
        </div>
      </div>
      <div class="scard-stats">
        <div class="scard-st"><div class="v" style="color:var(--acc)">${(p[F.toc]/t).toFixed(1)}</div><div class="l">PTS</div></div>
        <div class="scard-st"><div class="v">${((p[F.nap]+p[F.obr])/t).toFixed(1)}</div><div class="l">SK</div></div>
        <div class="scard-st"><div class="v">${(p[F.pod]/t).toFixed(1)}</div><div class="l">AS</div></div>
        <div class="scard-st"><div class="v" style="color:var(--green)">${(p[F.efe]/t).toFixed(1)}</div><div class="l">EFE</div></div>
      </div>
    </div>`;
  }).join('');
  document.getElementById('srch-results').innerHTML=html||'<div class="empty" style="padding:30px;text-align:center">Ni rezultatov — poskusi drugačne filtre</div>';
  renderCmpSection();
  requestAnimationFrame(()=>staggerReveal(document.getElementById('srch-results'),'.scard'));
}
function resetSearch(){
  ['srch','srch-pts','srch-reb','srch-ast','srch-efe','srch-games'].forEach(id=>{const el=document.getElementById(id);if(el)el.value='';});
  const tm=document.getElementById('srch-team');if(tm)tm.value='';
  doSearch();
}

function selectPlayer2(idx){
  const p=P[idx];
  if(selectedPlayers.includes(p)){selectedPlayers=selectedPlayers.filter(s=>s!==p);}
  else{if(selectedPlayers.length>=2)selectedPlayers.shift();selectedPlayers.push(p);}
  doSearch();
}

function renderCmpSection(){
  const sec=document.getElementById('cmp-section');
  if(selectedPlayers.length<2){sec.innerHTML='';return;}
  const [a,b]=selectedPlayers;
  const ca=TEAM_COLORS[a[F.team].split(' / ')[0]]||'#f97316';
  const cb=TEAM_COLORS[b[F.team].split(' / ')[0]]||'#3b82f6';
  const rows=[
    {lbl:'TOČ/tm',va:a[F.toc]/a[F.T],vb:b[F.toc]/b[F.T],dec:1},
    {lbl:'SK/tm',va:(a[F.nap]+a[F.obr])/a[F.T],vb:(b[F.nap]+b[F.obr])/b[F.T],dec:1},
    {lbl:'POD/tm',va:a[F.pod]/a[F.T],vb:b[F.pod]/b[F.T],dec:1},
    {lbl:'2T%',va:pct(a[F.fg2m],a[F.fg2a]),vb:pct(b[F.fg2m],b[F.fg2a]),dec:1,suf:'%'},
    {lbl:'3T%',va:pct(a[F.fg3m],a[F.fg3a]),vb:pct(b[F.fg3m],b[F.fg3a]),dec:1,suf:'%'},
    {lbl:'TS%',va:tsOf(a),vb:tsOf(b),dec:1,suf:'%'},
    {lbl:'EFE/tm',va:a[F.efe]/a[F.T],vb:b[F.efe]/b[F.T],dec:1},
    {lbl:'USG%',va:usgOf(a),vb:usgOf(b),dec:1,suf:'%'},
    {lbl:'PER',va:perOf(a),vb:perOf(b),dec:1},
    {lbl:'+/−/tm',va:a[F.pm]/a[F.T],vb:b[F.pm]/b[F.T],dec:1},
  ];
  const fullRows=rows.map(r=>{
    const av=r.va??-999,bv=r.vb??-999,suf=r.suf||'',dec=r.dec??0;
    const aWin=av>bv,bWin=bv>av;
    const maxV=Math.max(Math.abs(av),Math.abs(bv))||1;
    const aPct=Math.abs(av)/maxV*100,bPct=Math.abs(bv)/maxV*100;
    return `<div class="cbar-row">
      <div class="cbar-name" style="text-align:right;color:${aWin?ca:'var(--mut)'}">${av>-999?fmt(av,dec)+suf:'—'}</div>
      <div class="cbar-bars">
        <div style="display:flex;justify-content:flex-end;margin-bottom:2px"><div style="width:${aPct}%;height:6px;background:${ca};border-radius:3px;opacity:${aWin?1:.4}"></div></div>
        <div class="cbar-lbl">${r.lbl}</div>
        <div style="display:flex;margin-top:2px"><div style="width:${bPct}%;height:6px;background:${cb};border-radius:3px;opacity:${bWin?1:.4}"></div></div>
      </div>
      <div class="cbar-name" style="color:${bWin?cb:'var(--mut)'}">${bv>-999?fmt(bv,dec)+suf:'—'}</div>
    </div>`;
  }).join('');
  sec.innerHTML=`<div class="section-title">PRIMERJAVA</div>
    <div style="background:var(--card);border:1px solid var(--border);border-radius:10px;overflow:hidden;max-width:600px">
      <div style="display:flex;justify-content:space-between;padding:12px 16px;background:var(--card2);border-bottom:1px solid var(--border)">
        <span style="font-family:var(--fh);font-size:1rem;color:${ca}">${a[F.name]}</span>
        <span style="color:var(--mut);font-size:.85rem">VS</span>
        <span style="font-family:var(--fh);font-size:1rem;color:${cb}">${b[F.name]}</span>
      </div>
      ${fullRows}
    </div>`;
}

// ═══════════════════════════════════════════════════
// PLAYER PROFILE
// ═══════════════════════════════════════════════════
function showPlayer(idx){
  const _raw=P[idx];if(!_raw)return;
  _routeWrite([currentLeague,'igralec',_raw[F.pid]]);
  // Združi vse vrstice istega igralca (prestop med sezono) v ENO sezonsko statistiko.
  // Posamezne ekipe shranimo v _byTeam za razčlenitev v profilu.
  const _rows=P.filter(x=>x[F.pid]===_raw[F.pid]);
  let p;
  if(_rows.length<=1){p=_raw;}
  else{
    p=[..._rows[0]];
    p[F.team]=_rows.map(r=>r[F.team]).join(' / ');
    [F.T,F.MIN,F.fg2m,F.fg2a,F.fg3m,F.fg3a,F.ftm,F.fta,F.toc,F.nap,F.obr,F.pod,F.sto,F.izs,F.izg,F.pz,F.blk,F.pre,F.pm,F.efe,F.pip,F.fb,F.sc].forEach(fi=>{p[fi]=_rows.reduce((s,r)=>s+r[fi],0);});
  }
  window._ppByTeam=_rows.length>1?_rows:null; // za razčlenitev po ekipah
  const color=TEAM_COLORS[(p[F.team]||'').split(' / ')[0]]||'#f97316';
  const overlay=document.getElementById('player-overlay');
  pokaziOverlay(overlay);document.body.style.overflow='hidden';
  const t=p[F.T];
  const fgm=p[F.fg2m]+p[F.fg3m],fga=p[F.fg2a]+p[F.fg3a];
  const totalSk=p[F.nap]+p[F.obr];
  const tsVal=tsOf(p),usgVal=usgOf(p),perVal=perOf(p);
  const atVal=p[F.izg]>0?Math.round(p[F.pod]/p[F.izg]*100)/100:null;
  const flrVal=fgm>=5?Math.round(p[F.pod]/(p[F.pod]+fgm)*1000)/10:null;

  const leagueQual=getLeaguePlayers().filter(x=>x[F.T]>=pragTekem(10));
  function leagueMax(fn){return Math.max(...leagueQual.map(fn),0.1);}
  function leagueAvg(fn){const v=leagueQual.map(fn);return v.length?v.reduce((a,b)=>a+b,0)/v.length:0;}
  const axes=[
    {lbl:'TOČ',val:t>0?p[F.toc]/t:0,max:leagueMax(x=>x[F.toc]/x[F.T])},
    {lbl:'SK',val:t>0?totalSk/t:0,max:leagueMax(x=>(x[F.nap]+x[F.obr])/x[F.T])},
    {lbl:'POD',val:t>0?p[F.pod]/t:0,max:leagueMax(x=>x[F.pod]/x[F.T])},
    {lbl:'STO',val:t>0?p[F.sto]/t:0,max:leagueMax(x=>x[F.sto]/x[F.T])},
    {lbl:'BLK',val:t>0?p[F.blk]/t:0,max:leagueMax(x=>x[F.blk]/x[F.T])},
    {lbl:'EFE',val:t>0?p[F.efe]/t:0,max:leagueMax(x=>x[F.efe]/x[F.T])},
  ];
  const axesAvg=[leagueAvg(x=>x[F.toc]/x[F.T]),leagueAvg(x=>(x[F.nap]+x[F.obr])/x[F.T]),leagueAvg(x=>x[F.pod]/x[F.T]),leagueAvg(x=>x[F.sto]/x[F.T]),leagueAvg(x=>x[F.blk]/x[F.T]),leagueAvg(x=>x[F.efe]/x[F.T])];

  // radar v barvi lige (smer A: barve ekip le kot oznaka, ne kot povrsina)
  const radarSVG=drawRadar(axes,axesAvg,currentLeague==='liga2'?'#3b82f6':currentLeague==='liga3'?'#a855f7':'#f97316');
  const scoringSVG=drawScoring(p[F.fg2m]*2,p[F.fg3m]*3,p[F.ftm],p[F.toc],color,t);
  const trendSVG=drawTrendChart(p[F.pid],color,'pts');

  function advBar(lbl,val,min,max,suf,tip,goodHigh=true){
    if(val===null)return '';
    const pctV=Math.max(0,Math.min(100,(val-min)/(max-min)*100));
    // Smer A: namesto semaforja (zelena/rumena/rdeca) siva vrstica, v barvi
    // lige le, kadar je igralec v zgornji tretjini (pri "manj je bolje" v spodnji).
    const dober=goodHigh?pctV>66:pctV<33;
    const barColor=dober?'var(--acc)':'var(--sub)';
    return `<div class="adv-row"><div class="adv-lbl stat-tip" data-tip="${tip}" style="cursor:help">${lbl} <span style="font-size:.6875rem;color:var(--mut)">?</span></div><div class="adv-bar-wrap"><div class="adv-bar" style="width:${pctV}%;background:${barColor}"></div></div><div class="adv-val">${val}${suf}</div></div>`;
  }

  window._ppPlayer=p;window._ppIdx=idx;
  overlay.innerHTML=`
  <div class="pp-modal">
    <button class="pp-close" aria-label="Zapri profil" onclick="closePlayer()">✕</button>
    <div class="sk-player-top">
      ${SKL.player(p,true)}
      <div class="ct-actions">${Court.playerStar(p)}${Portal.share("igralec",p[F.pid])}${Tehnicne.button('igralec',p[F.pid])}<button class="ct-btn" onclick="Studio.open('player',${+p[F.pid]})">Ustvari zgodbo ↗</button></div>
      <div id="sk-player-form">${SKL.playerForm(p[F.pid])}</div>
      ${Court.profile(p)}
      <div class="pp-hero-stats">
        ${(()=>{const be=computeBElo().ratings[p[F.pid]];if(!be)return '';const tier=be>=1700?'ELITA':be>=1620?'ODLIČEN':be>=1550?'DOBER':be>=1490?'POVPREČEN':'POD POVP.';return `<div class="pp-hs"><div class="pp-hs-v" data-count="${be}">0</div><div class="pp-hs-l">bElo · ${tier.toLowerCase()}</div></div>`;})()}
        ${leagueHasFullStats()?`        <div class="pp-hs"><div class="pp-hs-v" data-count="${tsVal!=null?tsVal.toFixed(0):0}" data-suf="%">0</div><div class="pp-hs-l">TS%</div></div>
        <div class="pp-hs"><div class="pp-hs-v" data-count="${(p[F.MIN]/t).toFixed(0)}" data-suf="'">0</div><div class="pp-hs-l">Min</div></div>`:`<div class="pp-hs"><div class="pp-hs-v" data-count="${(p[F.fg2m]/t).toFixed(1)}" data-dec="1">0</div><div class="pp-hs-l">Meti 2</div></div>
        <div class="pp-hs"><div class="pp-hs-v" data-count="${(p[F.fg3m]/t).toFixed(1)}" data-dec="1">0</div><div class="pp-hs-l">Meti 3</div></div>
        <div class="pp-hs"><div class="pp-hs-v" data-count="${pct(p[F.ftm],p[F.fta])||0}" data-suf="%">0</div><div class="pp-hs-l">PM %</div></div>
        <div class="pp-hs"><div class="pp-hs-v" data-count="${(p[F.pz]/t).toFixed(1)}" data-dec="1">0</div><div class="pp-hs-l">Osebne</div></div>`}
      </div>
      <div class="pp-hero-actions">
        <div class="pp-hero-share" onclick="openShareCard(${idx})">
          <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M4 12v8a2 2 0 002 2h12a2 2 0 002-2v-8M16 6l-4-4-4 4M12 2v14"/></svg>
          Deli
        </div>
        ${(_isExcludedTeam(p[F.team])||P.filter(x=>x[F.pid]===p[F.pid]).reduce((s,x)=>s+x[F.T],0)<pragTekem(5))?'':`<div class="pp-hero-share pp-hero-share-2k" onclick="open2KCard(${idx})">
          2K kartica
        </div>`}
      </div>
    </div>
    <div class="pp-body">
      <div class="pp-left">
        ${leagueHasFullStats()?`<div class="pp-section-title">PROFIL (vs liga)</div>${radarSVG}
        <div class="pp-section-title" style="margin-top:14px">TOČKE PO TIPU META</div>${scoringSVG}`:`<div class="pp-section-title">TOČKE PO TIPU META</div>${scoringSVG}`}
        <div class="pp-section-title" style="margin-top:14px">FORMA SKOZI SEZONO</div><div id="trend-chart-wrap">${trendSVG}</div>
        ${_kmNaVoljo()?'<div class="pp-section-title" style="margin-top:14px">KARTA METOV</div><div id="km-igralec"><div class="empty">Nalagam mete…</div></div><div id="pet-igralec"></div>':''}
      </div>
      <div class="pp-right">
        ${leagueHasFullStats()?`<div class="pp-section-title">NAPREDNA STATISTIKA</div>
        <div class="adv-grid">
          ${advBar('TS%',tsVal,40,75,'%','TS% = Točke / (2×(FGA+0.44×FTA)) | Najboljši strelski % | Povp. liga ≈55%')}
          ${advBar('USG%',usgVal,5,40,'%','USG% = % napadov ki gre skozi tega igralca | 30%+ zvezda | 15-20% role player')}
          ${advBar('PER',perVal,0,35,'','PER = ena številka za celotno vrednost | Povp. liga ≈15 | 20+ odlično')}
          ${advBar('A/T',atVal,0,5,'','A/T = Asistence / Izgube | 2.0+ dober razdeljevalec | pod 1.0 preveč izgub')}
          ${advBar('FLR%',flrVal,0,70,'%','FLR% = AST/(AST+FGM) | Visok % = organizator | Nizek % = finišer/strelec')}
          ${advBar('+/−/tm',fmt(p[F.pm]/t),-15,15,'','+/− na tekmo')}
        </div>`:`<div style="background:rgba(255,255,255,.03);border:1px solid var(--border);border-radius:10px;padding:12px 14px;font-size:.78rem;color:var(--mut);font-family:var(--fm);margin-bottom:14px">ℹ️ Ta liga beleži le osnovno statistiko (točke in meti). Napredne metrike niso na voljo.</div>`}
        <div class="pp-section-title"${leagueHasFullStats()?'':' style="margin-top:0"'}>STATISTIKA SEZONE</div>
        <table class="pp-table">
          <tr><th>STAT</th><th>SKUPNO</th><th>/TM</th></tr>
          ${leagueHasFullStats()?`<tr><td>Minute</td><td>${fmt(p[F.MIN],0)}</td><td>${fmt(p[F.MIN]/t,1)}</td></tr>`:''}
          <tr><td><span class="stat-tip" data-tip="TOČ — Skupno število točk v sezoni">Točke</span></td><td>${p[F.toc]}</td><td>${fmt(p[F.toc]/t)}</td></tr>
          ${leagueHasFullStats()?`<tr><td><span class="stat-tip" data-tip="2T% — Zadeti / Vrženi meti za 2 točki&#10;Odstotek: zadeti/vsi × 100">2T (z/v)</span></td><td>${p[F.fg2m]}/${p[F.fg2a]}</td><td class="${pctCls(pct(p[F.fg2m],p[F.fg2a]))}">${fmt(pct(p[F.fg2m],p[F.fg2a]))}%</td></tr>
          <tr><td><span class="stat-tip" data-tip="3T% — Zadeti / Vrženi meti za 3 točke&#10;35%+ = dober strelec">3T (z/v)</span></td><td>${p[F.fg3m]}/${p[F.fg3a]}</td><td class="${pctCls(pct(p[F.fg3m],p[F.fg3a]))}">${fmt(pct(p[F.fg3m],p[F.fg3a]))}%</td></tr>`:`<tr><td><span class="stat-tip" data-tip="Zadeti meti za 2 točki">Meti za 2</span></td><td>${p[F.fg2m]}</td><td>${fmt(p[F.fg2m]/t)}</td></tr>
          <tr><td><span class="stat-tip" data-tip="Zadeti meti za 3 točke">Meti za 3</span></td><td>${p[F.fg3m]}</td><td>${fmt(p[F.fg3m]/t)}</td></tr>`}
          <tr><td><span class="stat-tip" data-tip="PM% — Prosti meti: zadeti / vrženi&#10;75%+ = zanesljiv strelec prostih metov">PM (z/v)</span></td><td>${p[F.ftm]}/${p[F.fta]}</td><td class="${pctCls(pct(p[F.ftm],p[F.fta]))}">${fmt(pct(p[F.ftm],p[F.fta]))}%</td></tr>
          ${leagueHasFullStats()?`<tr><td><span class="stat-tip" data-tip="SK — Skoki: n = napadalni, o = obrambni&#10;Napadalni dajo ekipi drugo priložnost za napad.">Skoki (n/o)</span></td><td>${totalSk}</td><td>${fmt(totalSk/t)} (${fmt(p[F.nap]/t,1)}n+${fmt(p[F.obr]/t,1)}o)</td></tr>
          <tr><td><span class="stat-tip" data-tip="POD — Asistence&#10;Podaje ki neposredno vodijo do koša soigralca.">Podaje</span></td><td>${p[F.pod]}</td><td>${fmt(p[F.pod]/t)}</td></tr>
          <tr><td><span class="stat-tip" data-tip="STO / IZG&#10;STO = ukradene žoge&#10;IZG = izgube žoge (nasprotnik prevzame žogo)">STO / IZG</span></td><td>${p[F.sto]} / ${p[F.izg]}</td><td>${fmt(p[F.sto]/t)} / ${fmt(p[F.izg]/t)}</td></tr>
          <tr><td><span class="stat-tip" data-tip="BLK / PRE&#10;BLK = blokade ki si jih dal&#10;PRE = tvoji meti ki so bili blokirani">Blokade</span></td><td>${p[F.blk]}/${p[F.pre]}</td><td>${fmt(p[F.blk]/t)}</td></tr>
          <tr><td>+/−</td><td>${p[F.pm]>0?'+':''}${p[F.pm]}</td><td>${fmt(p[F.pm]/t)}</td></tr>
          <tr><td><span class="stat-tip" data-tip="EFE — Efektivnost (KZS)&#10;TOČ+SK+POD+STO+BLK minus zgrešeni meti, izgube in napake.&#10;Povprečje ≈ 10-15/tekmo">EFE</span></td><td>${p[F.efe]}</td><td>${fmt(p[F.efe]/t)}</td></tr>
          <tr><td><span class="stat-tip" data-tip="PiP — Points in the Paint&#10;Točke dosežene z metom iz raketinega območja.">Točke v raketi</span></td><td>${p[F.pip]}</td><td>${fmt(p[F.pip]/t)}</td></tr>
          <tr><td><span class="stat-tip" data-tip="FB — Fast Break Points&#10;Točke dosežene v protinapadih po ukradeni žogi ali skoku.">Fast break</span></td><td>${p[F.fb]}</td><td>${fmt(p[F.fb]/t)}</td></tr>`:`<tr><td><span class="stat-tip" data-tip="Osebne napake">Osebne napake</span></td><td>${p[F.pz]}</td><td>${fmt(p[F.pz]/t)}</td></tr>`}
        </table>
        ${window._ppByTeam?`<div class="pp-section-title" style="margin-top:16px">PO EKIPAH (PRESTOP)</div>
        <table class="pp-table">
          <tr><th>EKIPA</th><th>TEKEM</th><th>TOČ/TM</th><th>SK/TM</th><th>AS/TM</th></tr>
          ${window._ppByTeam.map(r=>{const rt=Math.max(r[F.T],1);const tc=TEAM_COLORS[r[F.team]]||'#888';return `<tr>
            <td><span style="display:inline-flex;align-items:center;gap:6px">${teamLogoHtml(r[F.team],18)}${r[F.team]}</span></td>
            <td>${r[F.T]}</td>
            <td>${fmt(r[F.toc]/rt)}</td>
            <td>${fmt((r[F.nap]+r[F.obr])/rt)}</td>
            <td>${fmt(r[F.pod]/rt)}</td>
          </tr>`;}).join('')}
        </table>`:''}
        <div class="pp-section-title" style="margin-top:16px">PRIMERJAJ Z...</div>
        <input class="si" id="pp-srch" type="text" placeholder="Išči igralca..." oninput="ppSearch()" style="width:100%;margin-bottom:8px">
        <div id="pp-srch-results" style="max-height:180px;overflow-y:auto;border-radius:7px;border:1px solid var(--border)"></div>
        <div id="pp-cmp-wrap" style="margin-top:12px"></div>
        <div style="margin-top:20px;border-top:1px solid var(--border);padding-top:16px">
          <div class="pp-section-title" style="display:flex;justify-content:space-between;align-items:center">
            <span>KARIERA</span>
            <button onclick="loadPlayerCareer()" style="font-size:.6875rem;background:var(--card2);border:1px solid var(--border2);color:var(--mut);padding:3px 8px;border-radius:4px;cursor:pointer">↻ Naloži</button>
          </div>
          <div id="pp-career-wrap"><div class="empty" style="font-size:.72rem">Klikni ↻ za karierne podatke</div></div>
        </div>
      </div>
    </div>
  </div>`;
  window._currentPid = p[F.pid];
  // Activate count-up animations in the profile hero + stats
  _kmNapolni('km-igralec',m=>m.pid===p[F.pid]);
  _petIgralec(p[F.pid],p[F.team]);
  requestAnimationFrame(()=>{
    const ov=document.getElementById('player-overlay');
    activateCounters(ov);
  });
  overlay.firstElementChild.scrollTop=0;
  Court.years(p);
  requestAnimationFrame(Court.portrait);
}

async function loadPlayerCareer() {
  const wrap = document.getElementById('pp-career-wrap');
  if(!wrap) return;
  const pid = window._currentPid;
  if(!pid) { wrap.innerHTML='<div class="empty">Ni podatka o igralcu</div>'; return; }

  wrap.innerHTML = '<div class="empty">⏳ Nalagam...</div>';

  const curPlayer = P.find(p => p[F.pid] === pid);
  const curTeam = curPlayer ? curPlayer[F.team] : null;
  const curSeasonId = 26;

  try {
    // Get full competition history
    const compResp = await fetch(`https://api.kzs.si/api/v1/public/players/${pid}/competitions`)
      .then(r => r.json()).catch(() => null);

    // Filter: samo članske lige (1./2./3. SKL), preskočimo pokale, reprezentanco, mladinske
    const leagueComps = (compResp?.data?.competitionObjs || [])
      .filter(c =>
        c.category === 'ABSOLUTE' &&
        c.type === 'LEAGUE' &&
        ['FIRST','SECOND','THIRD'].includes(c.rank)
      )
      .sort((a,b) => b.competitionStartYear - a.competitionStartYear);

    // Map startYear to seasonId (startYear 2025 = seasonId 26)
    const yearToSeasonId = y => parseInt(y) - 1999;

    // Get unique seasonIds - current + last 3 seasons only
    const allSeasonIds = [...new Set(leagueComps.map(c => yearToSeasonId(c.competitionStartYear)))]
      .filter(sid => sid >= 13 && sid <= 26)
      .sort((a,b) => b - a);
    const seasonIds = allSeasonIds; // vse sezone
    // Fetch current team + stats in parallel
    const [teamResp, ...results] = await Promise.all([
      fetch(`https://api.kzs.si/api/v1/public/teamPlayers/byPlayer/${pid}`)
        .then(r => r.json()).catch(() => null),
      ...seasonIds.map(sid =>
        fetch(`https://api.kzs.si/api/v1/public/players/${pid}/stats?seasonId=${sid}`)
          .then(r => r.json())
          .then(d => ({sid, stats: d.data?.competitionStats||[]}))
          .catch(() => ({sid, stats:[]}))
      )
    ]);
    const currentTeam = teamResp?.data?.team?.teamApplication?.name || curTeam;

    // Determine competition type from rank/category
    const compType = s => {
      if(s.competitionRank==='FIRST') return {label: s.competitionName||'1. liga', color:'var(--acc)'};
      if(s.competitionRank==='SECOND') return {label: s.competitionName||'2. liga', color:'#60a5fa'};
      if(s.competitionRank==='THIRD') return {label: s.competitionName||'3. liga', color:'#a855f7'};
      if(s.competitionType==='NATIONAL') return {label: s.competitionName||'Reprezentanca', color:'#22c55e'};
      return {label: s.competitionName||`Liga #${s.competitionId}`, color:'var(--mut)'};
    };

    const rows = [];
    results.forEach(({sid, stats}) => {
      stats.forEach(s => {
        if(s.played < 2) return;
        // Samo članske lige (1./2./3. SKL) - preskočimo pokale, reprezentanco, mladinske
        if(!['FIRST','SECOND','THIRD'].includes(s.competitionRank)) return;
        if(s.competitionCategory && s.competitionCategory !== 'ABSOLUTE') return;
        const ct = compType(s);
        // Show club only for current season (we know it from P array)
        const isCurrentSeason = sid === curSeasonId;
        rows.push({
          season: SEASON_NAMES[sid] || `20${sid-1}/${sid}`,
          comp: ct.label,
          color: ct.color,
          klub: isCurrentSeason ? (currentTeam || '—') : '—',
          T: s.played,
          pts: (s.avgpts||0).toFixed(1),
          reb: ((s.avgrd||0)+(s.avgro||0)).toFixed(1),
          ast: (s.avgass||0).toFixed(1),
          blk: (s.avgblag||0).toFixed(1),
          efe: s.played>0 ? ((s.efficiency||0)/s.played).toFixed(1) : '—',
          mins: (s.avgmins||0).toFixed(0),
          fg2pct: s.a2>0 ? Math.round(s.m2/s.a2*100)+'%' : '—',
          fg3pct: s.a3>0 ? Math.round(s.m3/s.a3*100)+'%' : '—',
        });
      });
    });

    if(!rows.length) { wrap.innerHTML='<div class="empty">Ni kariernih podatkov</div>'; return; }

    // Sort season desc, within season: main league first, then cup/national
    rows.sort((a,b) => b.season.localeCompare(a.season) || a.color.localeCompare(b.color));

    const tableRows = rows.map(r => `<tr>
      <td style="color:var(--mut);white-space:nowrap">${r.season}</td>
      <td style="color:${r.color};font-weight:600;font-size:.73rem">${r.comp}</td>
      <td style="color:var(--sub);font-size:.72rem">${r.klub||'—'}</td>
      <td>${r.T}</td>
      <td style="color:var(--acc);font-weight:700">${r.pts}</td>
      <td>${r.reb}</td>
      <td>${r.ast}</td>
      <td>${r.blk}</td>
      <td style="color:#22c55e">${r.efe}</td>
      <td style="color:var(--mut);font-size:.7rem">${r.mins}'</td>
      <td style="color:var(--mut);font-size:.7rem">${r.fg2pct}</td>
      <td style="color:var(--mut);font-size:.7rem">${r.fg3pct}</td>
    </tr>`).join('');

    wrap.innerHTML = `<div style="overflow-x:auto;margin-top:8px">

      <table class="pp-table">
        <thead><tr>
          <th>Sezona</th><th>Liga</th><th>Klub</th><th>T</th>
          <th>PTS</th><th>SK</th><th>AS</th><th>BLK</th>
          <th>EFE</th><th>MIN</th><th>2T%</th><th>3T%</th>
        </tr></thead>
        <tbody>${tableRows}</tbody>
      </table></div>`;
  } catch(e) {
    wrap.innerHTML = '<div class="empty">Napaka pri nalaganju</div>';
  }
}

function drawTrend(pid, color){
  const log=playerGameLog[pid];
  if(!log||log.length<2)return '';

  // Split into redni del and playoff
  const pfPhases=new Set(['Četrtfinale','Polfinale','Finale','Osmina finala']);
  const rdLog=log.filter(g=>{
    const m=allMatches.find(x=>x.id===g.matchId);
    const ph=m?.competitions?.[0]?.competitionPhaseName||'';
    return !pfPhases.has(ph);
  });
  const pfLog=log.filter(g=>{
    const m=allMatches.find(x=>x.id===g.matchId);
    const ph=m?.competitions?.[0]?.competitionPhaseName||'';
    return pfPhases.has(ph);
  });

  // Use last 10 from RD + all playoff
  const rdLast=rdLog.slice(-10);
  const allGames=[...rdLast,...pfLog];
  if(allGames.length<2)return '';

  const w=280,h=110,padL=8,padR=8,padT=24,padB=24;
  const bw=Math.max(4,Math.floor((w-padL-padR)/allGames.length)-3);
  const chartH=h-padT-padB;
  const maxEfe=Math.max(...allGames.map(g=>g.efe),1);

  let bars='',labels='';

  // Divider line between RD and playoff
  const hasPf=pfLog.length>0;
  if(hasPf&&rdLast.length>0){
    const divX=padL+rdLast.length*(bw+3)-1;
    bars+=`<line x1="${divX}" y1="${padT-4}" x2="${divX}" y2="${padT+chartH}" stroke="rgba(249,115,22,.4)" stroke-width="1" stroke-dasharray="3,2"/>`;
    bars+=`<text x="${divX+3}" y="${padT-6}" font-size="7" fill="rgba(249,115,22,.7)" font-family="Inter,sans-serif">KONČNICA</text>`;
  }

  allGames.forEach((g,i)=>{
    const bh=g.efe>0?Math.max(4,Math.round(g.efe/maxEfe*chartH)):4;
    const col=g.efe>15?'#34d399':g.efe>8?'#facc15':g.efe>0?'#f97316':'#f87171';
    const x=padL+i*(bw+3);
    const y=padT+chartH-bh;
    const isPf=i>=rdLast.length&&hasPf;

    bars+=`<rect x="${x}" y="${y}" width="${bw}" height="${bh}" fill="${col}" rx="2" opacity="${isPf?1:.8}"/>`;
    if(bh>12){
      bars+=`<text x="${x+bw/2}" y="${y-2}" font-size="7" text-anchor="middle" fill="${col}" font-family="Inter,sans-serif" font-weight="600">${g.efe}</text>`;
    }

    // Label: round for RD, QF/SF/F for playoff
    let lbl;
    if(isPf){
      const m=allMatches.find(x=>x.id===g.matchId);
      const ph=m?.competitions?.[0]?.competitionPhaseName||'';
      lbl=ph==='Četrtfinale'?'QF'+g.round:ph==='Polfinale'?'SF'+g.round:ph==='Finale'?'F'+g.round:'T'+g.round;
    } else {
      lbl='K'+g.round;
    }
    labels+=`<text x="${x+bw/2}" y="${h-6}" font-size="7" text-anchor="middle" fill="${isPf?'rgba(249,115,22,.6)':'rgba(148,163,184,.4)'}" font-family="Inter,sans-serif">${lbl}</text>`;

    bars+=`<rect x="${x}" y="${padT}" width="${bw}" height="${chartH}" fill="transparent" class="trend-hover"
      data-tip="${lbl} | ${g.pts}pts · ${g.reb}sk · ${g.ast}ast · EFE:${g.efe}"
      onmouseenter="showTrendTip(event,this)" onmouseleave="hideTrendTip()"/>`;
  });

  const zeroY=padT+chartH;
  bars+=`<line x1="${padL}" y1="${zeroY}" x2="${w-padR}" y2="${zeroY}" stroke="rgba(255,255,255,.1)" stroke-width="1"/>`;
  bars+=`<text x="${padL}" y="14" font-size="8" fill="rgba(148,163,184,.5)" font-family="Inter,sans-serif">EFE po krogu${hasPf?' (RD + Končnica)':' (zadnjih 10)'}</text>`;

  return `<div style="position:relative">
    <svg viewBox="0 0 ${w} ${h}" style="width:100%;display:block;overflow:visible">
      ${bars}${labels}
    </svg>
    <div id="trend-tip" style="display:none;position:absolute;background:var(--card2);border:1px solid var(--border2);border-radius:6px;padding:5px 10px;font-size:.72rem;color:var(--text);font-family:var(--fm);white-space:nowrap;pointer-events:none;z-index:10"></div>
  </div>`;
}

// ═══ INTERACTIVE TREND CHART (line + avg, stat switcher) ═══
let _trendStat='pts'; let _trendPid=null;
function drawTrendChart(pid, color, stat){
  _trendPid=pid; _trendStat=stat||_trendStat;
  const log=playerGameLog[pid];
  if(!log||log.length<2)return '<div class="empty" style="font-size:.75rem">Premalo tekem za graf</div>';

  // ─── bElo veja: kumulativni razvoj moči (lasten y-obseg okrog 1500) ───
  const _statMetaBtns=[['pts','Točke'],['reb','Skoki'],['ast','Asist.'],['efe','EFE'],['belo','bElo ★']];
  const _btnHtml=()=>_statMetaBtns.map(([k,l])=>{
    const cmap={pts:'#f97316',reb:'#3b82f6',ast:'#a855f7',efe:'#10b981',belo:'#fbbf24'};
    const mc=cmap[k];
    return `<button onclick="switchTrendStat('${k}','${color}')" style="padding:5px 12px;border-radius:8px;border:1px solid ${k===_trendStat?mc:'var(--border)'};background:${k===_trendStat?mc+'22':'transparent'};color:${k===_trendStat?mc:'var(--mut)'};font-family:var(--fh);font-size:.72rem;font-weight:600;cursor:pointer;transition:all .15s">${l}</button>`;
  }).join('');

  if(_trendStat==='belo'){
    const be=computeBElo();
    const hist=(be.history[pid]||[]).slice();
    const wrapBtns=`<div style="display:flex;gap:6px;margin-bottom:12px;flex-wrap:wrap">${_btnHtml()}</div>`;
    if(hist.length<2)return `<div style="position:relative">${wrapBtns}<div class="empty" style="font-size:.75rem">Premalo tekem za bElo graf</div></div>`;
    const col='#fbbf24';
    const W=560,H=220,padL=44,padR=16,padT=20,padB=30;
    const cw=W-padL-padR,ch=H-padT-padB,n=hist.length;
    const vals=hist.map(h=>h.belo);
    const lo=Math.min(1500,...vals)-20, hi=Math.max(1500,...vals)+20;
    const xAt=i=>padL+(n===1?cw/2:i/(n-1)*cw);
    const yAt=v=>padT+ch-((v-lo)/(hi-lo||1))*ch;
    const gid='be'+Math.random().toString(36).slice(2,7);
    let svg=`<svg viewBox="0 0 ${W} ${H}" style="width:100%;display:block;overflow:visible">
      <defs><linearGradient id="${gid}" x1="0" y1="0" x2="0" y2="1"><stop offset="0%" stop-color="${col}" stop-opacity="0.28"/><stop offset="100%" stop-color="${col}" stop-opacity="0"/></linearGradient></defs>`;
    // gridlines + labels
    [0,0.25,0.5,0.75,1].forEach(f=>{
      const y=padT+ch-f*ch;const v=Math.round(lo+(hi-lo)*f);
      svg+=`<line x1="${padL}" y1="${y}" x2="${W-padR}" y2="${y}" stroke="rgba(255,255,255,.05)"/>`;
      svg+=`<text x="${padL-6}" y="${y+3}" font-size="9" fill="var(--mut)" text-anchor="end" font-family="Inter,sans-serif">${v}</text>`;
    });
    // sidro 1500 (povprečje lige)
    if(1500>=lo&&1500<=hi){
      const y15=yAt(1500);
      svg+=`<line x1="${padL}" y1="${y15}" x2="${W-padR}" y2="${y15}" stroke="var(--mut)" stroke-width="1" stroke-dasharray="5,4" opacity=".5"/>`;
      svg+=`<text x="${W-padR}" y="${y15-4}" font-size="9" fill="var(--mut)" text-anchor="end" font-family="Inter,sans-serif">1500 povp.</text>`;
    }
    // path + area
    let linePath='';
    hist.forEach((h,i)=>{const x=xAt(i),y=yAt(h.belo);linePath+=(i===0?`M${x},${y}`:`L${x},${y}`);});
    svg+=`<path d="${linePath}L${xAt(n-1)},${padT+ch}L${xAt(0)},${padT+ch}Z" fill="url(#${gid})"/>`;
    svg+=`<path d="${linePath}" fill="none" stroke="${col}" stroke-width="2.5" stroke-linejoin="round" stroke-linecap="round" style="filter:drop-shadow(0 0 4px ${col}66)"/>`;
    hist.forEach((h,i)=>{
      const x=xAt(i),y=yAt(h.belo);
      svg+=`<circle cx="${x}" cy="${y}" r="3.5" fill="${col}" class="trend-pt" data-tip="K${h.round} · bElo ${h.belo}" onmouseenter="showTrendTip(event,this)" onmouseleave="hideTrendTip()" style="cursor:pointer"/>`;
    });
    svg+=`</svg>`;
    return `<div style="position:relative">${wrapBtns}${svg}
      <div id="trend-tip" style="display:none;position:absolute;background:var(--card2);border:1px solid var(--border2);border-radius:6px;padding:5px 10px;font-size:.72rem;color:var(--text);font-family:var(--fm);white-space:nowrap;pointer-events:none;z-index:10"></div>
    </div>`;
  }

  const pfPhases=new Set(['Četrtfinale','Polfinale','Finale','Osmina finala']);
  const games=log.slice().sort((a,b)=>{
    const ma=allMatches.find(x=>x.id===a.matchId),mb=allMatches.find(x=>x.id===b.matchId);
    return new Date(ma?.dateTime||0)-new Date(mb?.dateTime||0);
  });
  if(games.length<2)return '<div class="empty" style="font-size:.75rem">Premalo tekem za graf</div>';

  const statMeta={
    pts:{lbl:'Točke',key:'pts',col:'#f97316'},
    reb:{lbl:'Skoki',key:'reb',col:'#3b82f6'},
    ast:{lbl:'Asist.',key:'ast',col:'#a855f7'},
    efe:{lbl:'EFE',key:'efe',col:'#10b981'},
    belo:{lbl:'bElo ★',key:'belo',col:'#fbbf24'}
  };
  const sm=statMeta[_trendStat]||statMeta.pts;
  const vals=games.map(g=>g[sm.key]||0);
  const maxV=Math.max(...vals,1);
  const avg=vals.reduce((s,x)=>s+x,0)/vals.length;

  const W=560,H=220,padL=36,padR=16,padT=20,padB=40;
  const cw=W-padL-padR,ch=H-padT-padB;
  const n=games.length;
  const xAt=i=>padL+(n===1?cw/2:i/(n-1)*cw);
  const yAt=v=>padT+ch-(v/maxV)*ch;

  // Avg line
  const avgY=yAt(avg);

  // Build path + area
  let linePath='',areaPath='';
  games.forEach((g,i)=>{
    const x=xAt(i),y=yAt(g[sm.key]||0);
    linePath+=(i===0?`M${x},${y}`:`L${x},${y}`);
  });
  areaPath=linePath+`L${xAt(n-1)},${padT+ch}L${xAt(0)},${padT+ch}Z`;

  // Phase divider
  const firstPfIdx=games.findIndex(g=>{
    const m=allMatches.find(x=>x.id===g.matchId);
    return pfPhases.has(m?.competitions?.[0]?.competitionPhaseName||'');
  });

  const gid='tr'+Math.random().toString(36).slice(2,7);
  let svg=`<svg viewBox="0 0 ${W} ${H}" style="width:100%;display:block;overflow:visible">
    <defs><linearGradient id="${gid}" x1="0" y1="0" x2="0" y2="1">
      <stop offset="0%" stop-color="${sm.col}" stop-opacity="0.28"/>
      <stop offset="100%" stop-color="${sm.col}" stop-opacity="0"/>
    </linearGradient></defs>`;

  // Y gridlines
  [0,0.25,0.5,0.75,1].forEach(f=>{
    const y=padT+ch-f*ch;const v=Math.round(maxV*f);
    svg+=`<line x1="${padL}" y1="${y}" x2="${W-padR}" y2="${y}" stroke="rgba(255,255,255,.05)" stroke-width="1"/>`;
    svg+=`<text x="${padL-6}" y="${y+3}" font-size="9" fill="var(--mut)" text-anchor="end" font-family="Inter,sans-serif">${v}</text>`;
  });

  // Playoff shading
  if(firstPfIdx>0){
    const px=xAt(firstPfIdx);
    svg+=`<rect x="${px}" y="${padT}" width="${W-padR-px}" height="${ch}" fill="rgba(251,191,36,.05)"/>`;
    svg+=`<line x1="${px}" y1="${padT}" x2="${px}" y2="${padT+ch}" stroke="rgba(251,191,36,.4)" stroke-width="1" stroke-dasharray="4,3"/>`;
    svg+=`<text x="${px+4}" y="${padT+10}" font-size="8" fill="rgba(251,191,36,.8)" font-family="Inter,sans-serif">KONČNICA</text>`;
  }

  // Avg line
  svg+=`<line x1="${padL}" y1="${avgY}" x2="${W-padR}" y2="${avgY}" stroke="${sm.col}" stroke-width="1" stroke-dasharray="5,4" opacity=".5"/>`;
  svg+=`<text x="${W-padR}" y="${avgY-4}" font-size="9" fill="${sm.col}" text-anchor="end" font-family="Inter,sans-serif">povp. ${avg.toFixed(1)}</text>`;

  // Area + line
  svg+=`<path d="${areaPath}" fill="url(#${gid})"/>`;
  svg+=`<path d="${linePath}" fill="none" stroke="${sm.col}" stroke-width="2.5" stroke-linejoin="round" stroke-linecap="round" style="filter:drop-shadow(0 0 4px ${sm.col}66)"/>`;

  // Points
  games.forEach((g,i)=>{
    const x=xAt(i),y=yAt(g[sm.key]||0);
    const v=g[sm.key]||0;
    const above=v>=avg;
    svg+=`<circle cx="${x}" cy="${y}" r="4" fill="${above?sm.col:'var(--card)'}" stroke="${sm.col}" stroke-width="2"
      class="trend-pt" data-tip="K${g.round} · ${g.pts}t ${g.reb}sk ${g.ast}a · EFE ${g.efe}"
      onmouseenter="showTrendTip(event,this)" onmouseleave="hideTrendTip()" style="cursor:pointer"/>`;
  });

  svg+=`</svg>`;

  // Stat switcher buttons
  const btns=Object.entries(statMeta).map(([k,m])=>
    `<button onclick="switchTrendStat('${k}','${color}')" style="padding:5px 12px;border-radius:8px;border:1px solid ${k===_trendStat?m.col:'var(--border)'};background:${k===_trendStat?m.col+'22':'transparent'};color:${k===_trendStat?m.col:'var(--mut)'};font-family:var(--fh);font-size:.72rem;font-weight:600;cursor:pointer;transition:all .15s">${m.lbl}</button>`
  ).join('');

  return `<div style="position:relative">
    <div style="display:flex;gap:6px;margin-bottom:12px;flex-wrap:wrap">${btns}</div>
    ${svg}
    <div id="trend-tip" style="display:none;position:absolute;background:var(--card2);border:1px solid var(--border2);border-radius:6px;padding:5px 10px;font-size:.72rem;color:var(--text);font-family:var(--fm);white-space:nowrap;pointer-events:none;z-index:10"></div>
  </div>`;
}
function drawTeamTrend(teamName,color){
  // Collect finished matches for this team in chronological order
  const games=allMatches.filter(m=>m.status==='FINISHED'&&(m.firstTeamName===teamName||m.secondTeamName===teamName))
    .sort((a,b)=>new Date(a.dateTime)-new Date(b.dateTime));
  if(games.length<2)return '';
  const data=games.map(m=>{
    const home=m.firstTeamName===teamName;
    return {for:home?m.firstTeamScore:m.secondTeamScore, against:home?m.secondTeamScore:m.firstTeamScore, opp:home?m.secondTeamName:m.firstTeamName};
  });
  const W=560,H=200,padL=36,padR=16,padT=18,padB=30;
  const cw=W-padL-padR,ch=H-padT-padB,n=data.length;
  const maxV=Math.max(...data.map(d=>Math.max(d.for,d.against)),1);
  const xAt=i=>padL+(n===1?cw/2:i/(n-1)*cw);
  const yAt=v=>padT+ch-(v/maxV)*ch;
  let forPath='',agPath='';
  data.forEach((d,i)=>{
    forPath+=(i===0?'M':'L')+xAt(i)+','+yAt(d.for);
    agPath+=(i===0?'M':'L')+xAt(i)+','+yAt(d.against);
  });
  const gid='tt'+Math.random().toString(36).slice(2,6);
  let svg=`<svg viewBox="0 0 ${W} ${H}" style="width:100%;display:block">
    <defs><linearGradient id="${gid}" x1="0" y1="0" x2="0" y2="1"><stop offset="0%" stop-color="${color}" stop-opacity="0.2"/><stop offset="100%" stop-color="${color}" stop-opacity="0"/></linearGradient></defs>`;
  [0,0.5,1].forEach(f=>{const y=padT+ch-f*ch;svg+=`<line x1="${padL}" y1="${y}" x2="${W-padR}" y2="${y}" stroke="rgba(255,255,255,.05)"/><text x="${padL-6}" y="${y+3}" font-size="9" fill="var(--mut)" text-anchor="end" font-family="Inter,sans-serif">${Math.round(maxV*f)}</text>`;});
  svg+=`<path d="${forPath}L${xAt(n-1)},${padT+ch}L${xAt(0)},${padT+ch}Z" fill="url(#${gid})"/>`;
  svg+=`<path d="${forPath}" fill="none" stroke="${color}" stroke-width="2.5" stroke-linejoin="round" style="filter:drop-shadow(0 0 4px ${color}66)"/>`;
  svg+=`<path d="${agPath}" fill="none" stroke="#ef4444" stroke-width="2" stroke-dasharray="4,3" opacity=".7" stroke-linejoin="round"/>`;
  data.forEach((d,i)=>{
    svg+=`<circle cx="${xAt(i)}" cy="${yAt(d.for)}" r="3.5" fill="${color}" class="trend-pt" data-tip="vs ${d.opp}: ${d.for}:${d.against}" onmouseenter="showTrendTip(event,this)" onmouseleave="hideTrendTip()" style="cursor:pointer"/>`;
  });
  svg+=`</svg>`;
  return `<div style="position:relative">
    <div style="display:flex;gap:16px;margin-bottom:10px;font-size:.7rem;font-family:var(--fm)">
      <span style="color:${color}">● Dosežene</span>
      <span style="color:#ef4444">┄ Prejete</span>
    </div>
    ${svg}
    <div id="trend-tip" style="display:none;position:absolute;background:var(--card2);border:1px solid var(--border2);border-radius:6px;padding:5px 10px;font-size:.72rem;color:var(--text);font-family:var(--fm);white-space:nowrap;pointer-events:none;z-index:10"></div>
  </div>`;
}
function switchTrendStat(stat,color){
  _trendStat=stat;
  const container=document.getElementById('trend-chart-wrap');
  if(container&&_trendPid!=null)container.innerHTML=drawTrendChart(_trendPid,color,stat);
}

function showTrendTip(evt, el){
  const tip=document.getElementById('trend-tip');
  if(!tip)return;
  tip.textContent=el.getAttribute('data-tip');
  tip.style.display='block';
  const rect=el.getBoundingClientRect();
  const wrap=tip.parentElement.getBoundingClientRect();
  // Center on bar, but clamp so it never goes outside the container
  const idealLeft=rect.left-wrap.left+rect.width/2-tip.offsetWidth/2;
  const minLeft=4;
  const maxLeft=wrap.width-tip.offsetWidth-4;
  tip.style.left=Math.max(minLeft,Math.min(idealLeft,maxLeft))+'px';
  tip.style.top=Math.max(2,rect.top-wrap.top-tip.offsetHeight-6)+'px';
}
function hideTrendTip(){
  const tip=document.getElementById('trend-tip');
  if(tip)tip.style.display='none';
}

function closePlayer(){
  skrijOverlay('player-overlay');
  document.body.style.overflow='';
  // Profil se pogosto odpre iz boxscorea; tekma ostane odprta pod njim, zato
  // se naslov vrne nanjo in ne na zavihek v ozadju.
  const mo=document.getElementById('match-overlay');
  if(mo && getComputedStyle(mo).display!=='none' && liveMatchId){
    document.body.style.overflow='hidden';
    _routeWrite([currentLeague,'tekma',liveMatchId]);
  } else {
    _routeWrite(Tehnicne.returnPath(_routeTab()));
  }
}

function ppSearch(){
  const q=document.getElementById('pp-srch').value.toLowerCase();
  if(!q){document.getElementById('pp-srch-results').innerHTML='';return;}
  const results=getLeaguePlayers().filter(p=>p[F.name].toLowerCase().includes(q)&&p!==window._ppPlayer).slice(0,8);
  document.getElementById('pp-srch-results').innerHTML=results.map(p=>{
    const c=TEAM_COLORS[p[F.team].split(' / ')[0]]||'#888';
    return `<div onclick="ppCompare(${LP.indexOf(p)})" style="display:flex;align-items:center;gap:10px;padding:7px 12px;cursor:pointer;border-bottom:1px solid var(--border);transition:background .15s" onmouseover="this.style.background='rgba(249,115,22,.07)'" onmouseout="this.style.background=''">
      <div style="width:8px;height:8px;border-radius:50%;background:${c};flex-shrink:0"></div>
      <div style="flex:1;font-size:.82rem;font-weight:500">${p[F.name]}</div>
      <div style="font-size:.7rem;color:${c}">${p[F.team]}</div>
      <div style="font-family:var(--fm);font-size:.78rem;color:var(--sub)">${fmt(p[F.toc]/p[F.T])} TOČ</div>
    </div>`;
  }).join('')||'<div class="empty" style="padding:16px">Ni rezultatov</div>';
}

function ppCompare(idx2){
  const a=window._ppPlayer,b=P[idx2];
  const ca=TEAM_COLORS[a[F.team]]||'#f97316',cb=TEAM_COLORS[b[F.team]]||'#3b82f6';
  const cmpStats=[
    {lbl:'TOČ/tm',va:a[F.toc]/a[F.T],vb:b[F.toc]/b[F.T],dec:1,suf:''},
    {lbl:'SK/tm',va:(a[F.nap]+a[F.obr])/a[F.T],vb:(b[F.nap]+b[F.obr])/b[F.T],dec:1,suf:''},
    {lbl:'POD/tm',va:a[F.pod]/a[F.T],vb:b[F.pod]/b[F.T],dec:1,suf:''},
    {lbl:'2T%',va:pct(a[F.fg2m],a[F.fg2a]),vb:pct(b[F.fg2m],b[F.fg2a]),dec:1,suf:'%'},
    {lbl:'3T%',va:pct(a[F.fg3m],a[F.fg3a]),vb:pct(b[F.fg3m],b[F.fg3a]),dec:1,suf:'%'},
    {lbl:'TS%',va:tsOf(a),vb:tsOf(b),dec:1,suf:'%'},
    {lbl:'EFE/tm',va:a[F.efe]/a[F.T],vb:b[F.efe]/b[F.T],dec:1,suf:''},
    {lbl:'PER',va:perOf(a),vb:perOf(b),dec:1,suf:''},
    {lbl:'+/−/tm',va:a[F.pm]/a[F.T],vb:b[F.pm]/b[F.T],dec:1,suf:''},
  ];
  const fullRows=cmpStats.map(r=>{
    const av=r.va??-999,bv=r.vb??-999,suf=r.suf||'',dec=r.dec??0;
    const aWin=av>bv,bWin=bv>av;
    const maxV=Math.max(Math.abs(av),Math.abs(bv))||1;
    return `<div class="cbar-row">
      <div class="cbar-name" style="text-align:right;color:${aWin?ca:'var(--mut)'}">${av>-999?fmt(av,dec)+suf:'—'}</div>
      <div class="cbar-bars">
        <div style="display:flex;justify-content:flex-end;margin-bottom:2px"><div style="width:${Math.abs(av)/maxV*100}%;height:6px;background:${ca};border-radius:3px;opacity:${aWin?1:.4}"></div></div>
        <div class="cbar-lbl">${r.lbl}</div>
        <div style="display:flex;margin-top:2px"><div style="width:${Math.abs(bv)/maxV*100}%;height:6px;background:${cb};border-radius:3px;opacity:${bWin?1:.4}"></div></div>
      </div>
      <div class="cbar-name" style="color:${bWin?cb:'var(--mut)'}">${bv>-999?fmt(bv,dec)+suf:'—'}</div>
    </div>`;
  }).join('');
  document.getElementById('pp-cmp-wrap').innerHTML=`
    <div style="background:var(--card2);border:1px solid var(--border);border-radius:8px;overflow:hidden">
      <div style="display:flex;justify-content:space-between;padding:10px 14px;border-bottom:1px solid var(--border)">
        <span style="font-family:var(--fh);font-size:.95rem;color:${ca}">${a[F.name]}</span>
        <span style="color:var(--mut)">VS</span>
        <span style="font-family:var(--fh);font-size:.95rem;color:${cb}">${b[F.name]}</span>
      </div>
      <div style="padding:8px 14px">${fullRows}</div>
    </div>`;
  document.getElementById('pp-srch-results').innerHTML='';
  document.getElementById('pp-srch').value='';
}

// ═══════════════════════════════════════════════════
// RADAR & SCORING CHARTS
// ═══════════════════════════════════════════════════
function drawRadar(axes,avgVals,color){
  const N=axes.length,cx=140,cy=130,r=95,angleStep=(Math.PI*2)/N,startAngle=-Math.PI/2;
  // Delez med 0 in 1. Negativna vrednost (EFE) bi sicer tocko poslala cez
  // sredisce na nasprotno stran grafa, NaN pa bi prekinil poligon.
  const delez=(v,max)=>{const d=v/max;return isFinite(d)?Math.max(0,Math.min(d,1)):0;};
  function pt(i,ratio){const a=startAngle+i*angleStep;return[cx+Math.cos(a)*r*ratio,cy+Math.sin(a)*r*ratio];}
  let svg=`<svg viewBox="0 0 280 278" style="width:100%;max-width:280px;display:block;margin:0 auto">`;
  [.25,.5,.75,1].forEach(ring=>{const pts=axes.map((_,i)=>pt(i,ring).join(',')).join(' ');svg+=`<polygon points="${pts}" fill="none" stroke="${ring===1?'#2a2a40':'#1a1a30'}" stroke-width="${ring===1?1.5:.5}"/>`;});
  axes.forEach((_,i)=>{const[x,y]=pt(i,1);svg+=`<line x1="${cx}" y1="${cy}" x2="${x}" y2="${y}" stroke="#1e1e35" stroke-width="1"/>`;});
  const avgPts=axes.map((ax,i)=>{return pt(i,delez(avgVals[i]||0,ax.max)).join(',');}).join(' ');
  svg+=`<polygon points="${avgPts}" fill="rgba(148,163,184,.08)" stroke="rgba(148,163,184,.4)" stroke-width="1.5" stroke-dasharray="4,3"/>`;
  const playerPts=axes.map((ax,i)=>pt(i,delez(ax.val,ax.max)).join(',')).join(' ');
  svg+=`<polygon class="radar-poly" points="${playerPts}" fill="${color}33" stroke="${color}" stroke-width="2.5" style="transform-origin:140px 130px;filter:drop-shadow(0 0 6px ${color}66)"/>`;
  axes.forEach((ax,i)=>{const[x,y]=pt(i,delez(ax.val,ax.max));svg+=`<circle cx="${x}" cy="${y}" r="4" fill="${color}" stroke="var(--bg)" stroke-width="1.5"/>`;});
  axes.forEach((ax,i)=>{const[x,y]=pt(i,1.22);const anchor=x<cx-5?'end':x>cx+5?'start':'middle';svg+=`<text x="${x}" y="${y}" text-anchor="${anchor}" font-size="11" font-family="Inter,sans-serif" fill="#94a3b8" dominant-baseline="middle">${ax.lbl}</text>`;});
  svg+=`<line x1="10" y1="268" x2="28" y2="268" stroke="${color}" stroke-width="2"/><circle cx="19" cy="268" r="3" fill="${color}"/><text x="32" y="268" font-size="10" fill="#94a3b8" dominant-baseline="middle" font-family="Inter,sans-serif">Igralec</text><line x1="85" y1="268" x2="103" y2="268" stroke="rgba(148,163,184,.6)" stroke-width="1.5" stroke-dasharray="4,3"/><text x="107" y="268" font-size="10" fill="#94a3b8" dominant-baseline="middle" font-family="Inter,sans-serif">Povp. lige</text>`;
  svg+=`</svg>`;return svg;
}

function drawScoring(pts2,pts3,ptsFT,total,color,t){
  if(total===0)return '<div class="empty">Ni točk</div>';
  const pct2=pts2/total,pct3=pts3/total,pctFT=ptsFT/total;
  const colors=['#f97316','#3b82f6','#22c55e'];
  const labels=['Met za 2','Met za 3','Prosti meti'];
  const vals=[pts2,pts3,ptsFT];
  const pcts=[pct2,pct3,pctFT];
  // Donut chart
  const cx=70,cy=70,r=52,sw=22;
  const circ=2*Math.PI*r;
  let offset=0;
  let segs='';
  pcts.forEach((pc,i)=>{
    if(pc<=0)return;
    const len=pc*circ;
    segs+=`<circle cx="${cx}" cy="${cy}" r="${r}" fill="none" stroke="${colors[i]}" stroke-width="${sw}"
      stroke-dasharray="${len} ${circ-len}" stroke-dashoffset="${-offset}"
      transform="rotate(-90 ${cx} ${cy})" style="transition:stroke-dasharray .8s ease"/>`;
    offset+=len;
  });
  const donut=`<svg viewBox="0 0 140 140" style="width:140px;height:140px;flex-shrink:0">
    <circle cx="${cx}" cy="${cy}" r="${r}" fill="none" stroke="rgba(255,255,255,.05)" stroke-width="${sw}"/>
    ${segs}
    <text x="${cx}" y="${cy-4}" text-anchor="middle" font-family="var(--fs)" font-size="22" font-weight="800" fill="#fff">${total}</text>
    <text x="${cx}" y="${cy+14}" text-anchor="middle" font-family="var(--fm)" font-size="8" fill="var(--mut)">TOČK</text>
  </svg>`;
  const legend=labels.map((l,i)=>`
    <div class="pp-dl-row">
      <span class="pp-dl-dot" style="background:${colors[i]}"></span>
      <span style="color:var(--sub)">${l}</span>
      <span class="pp-dl-val" style="color:${colors[i]}">${Math.round(pcts[i]*100)}%</span>
    </div>`).join('');
  return `<div class="pp-donut-wrap">${donut}<div class="pp-donut-legend">${legend}
    <div style="font-size:.6875rem;color:var(--mut);margin-top:4px;font-family:var(--fm)">${(total/t).toFixed(1)} točk/tekmo</div>
  </div></div>`;
}

// ═══════════════════════════════════════════════════

// ═══════════════════════════════════════
// LIVE SCORES ENGINE
// ═══════════════════════════════════════

function getTodayMatches(matchList) {
  const now = new Date();
  const todayStart = new Date(now); todayStart.setHours(0,0,0,0);
  const todayEnd = new Date(now); todayEnd.setHours(23,59,59,999);
  return matchList.filter(m => {
    const d = new Date(m.dateTime);
    return d >= todayStart && d <= todayEnd;
  });
}

function getRecentMatches(matchList, days=3) {
  const now = new Date();
  const cutoff = new Date(now - days * 24 * 3600 * 1000);
  return matchList.filter(m => {
    const d = new Date(m.dateTime);
    return d >= cutoff && d <= now && m.status === 'FINISHED';
  }).sort((a,b) => new Date(b.dateTime) - new Date(a.dateTime));
}

function getUpcomingMatches(matchList, days=7) {
  const now = new Date();
  const cutoff = new Date(now.getTime() + days * 24 * 3600 * 1000);
  return matchList.filter(m => {
    const d = new Date(m.dateTime);
    return d > now && d <= cutoff && m.status !== 'FINISHED';
  }).sort((a,b) => new Date(a.dateTime) - new Date(b.dateTime));
}

function formatMatchTime(dateTime) {
  const d = new Date(dateTime);
  const now = new Date();
  const diff = now - d;
  const isToday = d.toDateString() === now.toDateString();
  const isTomorrow = new Date(now.getTime() + 86400000).toDateString() === d.toDateString();
  const time = uraTekme(dateTime);
  const pr = time ? ' · ' + time : '';
  if(isToday) return 'Danes' + pr;
  if(isTomorrow) return 'Jutri' + pr;
  return d.toLocaleDateString('sl', {day:'numeric', month:'short'}) + pr;
}

function buildLiveCard(m, lgKey) {
  const lg = LEAGUES[lgKey];
  const liveData = liveScores[m.id] || {};
  const isLive = m.status === 'LIVE' || liveData.isLive;
  const isFinished = m.status === 'FINISHED';
  const isUpcoming = !isLive && !isFinished;
  const c1 = TEAM_COLORS[normalizeTeamName(m.firstTeamName)] || lg.color;
  const c2 = TEAM_COLORS[normalizeTeamName(m.secondTeamName)] || '#888';
  const phaseName = m.competitions?.[0]?.competitionPhaseName || 'Redni del';
  const groupName = m.competitions?.[0]?.competitionPhaseGroupName || '';
  const groupTag = groupName ? ` · ${groupName}` : '';

  // Score display
  let scoreHtml = '';
  let headerRight = '';
  if(isLive) {
    const q = liveData.quarter || '?';
    const t = liveData.time || '';
    const s1 = liveData.score1 ?? m.firstTeamScore ?? 0;
    const s2 = liveData.score2 ?? m.secondTeamScore ?? 0;
    scoreHtml = `<div class="live-score" id="lscore-${m.id}">${s1} : ${s2}</div>`;
    headerRight = `<span class="live-pulse">V ŽIVO</span> <span class="live-quarter">Q${q} ${t}</span>`;
  } else if(isFinished) {
    const s1 = m.firstTeamScore ?? 0;
    const s2 = m.secondTeamScore ?? 0;
    const w1 = s1 > s2 ? 'font-weight:700' : 'opacity:.6';
    const w2 = s2 > s1 ? 'font-weight:700' : 'opacity:.6';
    scoreHtml = `<div class="live-score"><span style="${w1}">${s1}</span> : <span style="${w2}">${s2}</span></div>`;
    headerRight = '<span style="color:var(--green);font-weight:600">KONČANO</span>';
  } else {
    scoreHtml = `<div class="live-score upcoming">${formatMatchTime(m.dateTime)}</div>`;
    headerRight = '<span style="color:var(--mut)">NAČRTOVANO</span>';
  }

  // PBP ticker for live
  const ticker = liveData.ticker ? liveData.ticker.slice(-5).reverse().map(ev =>
    `<div class="live-ticker-item"><span class="live-ticker-time">${ev.time}</span><span>${ev.text}</span></div>`
  ).join('') : '';

  // Smer A: dve vrstici (logotip, ime, rezultat) kot na sportnih portalih.
  // Zmagovalec bel in odebeljen, porazenec siv; barve ekip le v logotipu.
  let w1=false,w2=false;
  if(isFinished){const a=m.firstTeamScore??0,b=m.secondTeamScore??0;w1=a>b;w2=b>a;}
  const s1=isLive?(liveData.score1??m.firstTeamScore??0):(m.firstTeamScore??'');
  const s2=isLive?(liveData.score2??m.secondTeamScore??0):(m.secondTeamScore??'');
  let stanje;
  if(isLive) stanje=`<span class="lc-zivo"><i></i>V živo · Q${liveData.quarter||'?'} ${liveData.time||''}</span>`;
  else if(isFinished) stanje=`<span class="lc-st">Končano</span>`;
  else stanje=`<span class="lc-st lc-ura">${formatMatchTime(m.dateTime)}</span>`;
  const vrsta=(ime,rez,zmaga,poraz,id)=>`<div class="lc-vrsta${zmaga?' zm':''}${poraz?' po':''}">
      ${teamLogoHtml(ime,26,'')}<span class="lc-ime">${ime}</span>
      ${isUpcoming?'':`<span class="lc-rez" id="${id}">${rez}</span>`}
    </div>`;
  return `<div class="live-card lc-a ${isLive?'is-live':''} ${isUpcoming&&new Date(m.dateTime).toDateString()===new Date().toDateString()?'is-today':''}"
    onclick="openMatch(${m.id})">
    <div class="lc-glava"><span>${getRoundLabel(m)} · ${phaseName}${groupTag}</span>${stanje}</div>
    ${vrsta(m.firstTeamName,s1,w1,w2,'lscore-'+m.id+'-1')}
    ${vrsta(m.secondTeamName,s2,w2,w1,'lscore-'+m.id+'-2')}
    ${(m.sportHallName||m.attendance>0)?`<div class="lc-noga">${m.sportHallName||''}${m.attendance>0?` · ${m.attendance} gledalcev`:''}</div>`:''}
    ${isLive && ticker ? `<div class="live-ticker">${ticker}</div>` : ''}
  </div>`;
}

function renderLiveTab() {
  const wrap = document.getElementById('live-wrap');
  if(!wrap) return;

  // Gather matches from current league (or all if we had all)
  const matches = allMatches;
  if(!matches.length) {
    wrap.innerHTML = `<div class="live-empty"><div class="live-empty-icon">🏀</div>Za izbrano ligo še ni tekem.</div>`;
    return;
  }

  const lgKey = currentLeague;
  const liveMatches = matches.filter(m => m.status === 'LIVE');
  const todayMatches = getTodayMatches(matches).filter(m => m.status !== 'LIVE');
  const todayIds=new Set([...todayMatches,...liveMatches].map(m=>m.id));
  const other=matches.filter(m=>!todayIds.has(m.id));
  const recentMatches = other.filter(m=>m.status==='FINISHED').sort((a,b)=>new Date(b.dateTime)-new Date(a.dateTime));
  const upcomingMatches = getUpcomingMatches(other, 365);

  let html = '';

  // LIVE section
  if(liveMatches.length) {
    html += `<div class="live-section-title" style="color:#ef4444">V ŽIVO (${liveMatches.length})</div>`;
    html += `<div class="live-container" style="margin-bottom:24px">`;
    html += liveMatches.map(m => buildLiveCard(m, lgKey)).join('');
    html += `</div>`;
  }

  // TODAY section
  if(todayMatches.length) {
    html += `<div class="sec-head">Danes</div>`;
    html += `<div class="live-container" style="margin-bottom:24px">`;
    html += todayMatches.map(m => buildLiveCard(m, lgKey)).join('');
    html += `</div>`;
  }

  // No live/today
  if(!liveMatches.length && !todayMatches.length) {
    html += `<div class="sk-empty-live">Danes ni tekem v izbrani ligi. <button class="sk-link" onclick="showTab('tekme')">Vse tekme →</button></div>`;
  }

  // RECENT section
  if(recentMatches.length) {
    html += `<div class="sec-head">Zadnji rezultati</div>`;
    html += `<div class="live-container" style="margin-bottom:24px">`;
    html += recentMatches.slice(0,6).map(m => buildLiveCard(m, lgKey)).join('');
    html += `</div>`;
  }

  // UPCOMING section
  if(upcomingMatches.length) {
    html += `<div class="live-section-title" style="color:var(--mut)">Prihajajoče tekme</div>`;
    html += `<div class="live-container">`;
    html += upcomingMatches.slice(0,8).map(m => buildLiveCard(m, lgKey)).join('');
    html += `</div>`;
  }

  wrap.innerHTML = html || `<div class="live-empty"><div class="live-empty-icon">📭</div>Ni tekem za prikaz</div>`;

  // Update last refresh time
  const upd = document.getElementById('live-last-update');
  if(upd) upd.textContent = 'Posodobljeno: ' + new Date().toLocaleTimeString('sl', {hour:'2-digit',minute:'2-digit',second:'2-digit'});
}

function refreshLive() {
  // Re-subscribe WebSocket and re-render
  subscribeToLiveMatches();
  renderLiveTab();
}

// Enhanced WebSocket handler
function handleLiveScore(msg) {
  if (!msg?.matchId) return;

  msg.matchId=Number(msg.matchId);
  Court.notify(msg);
  Portal.update(msg);
  const eventMatch=allMatches.find(m=>m.id===msg.matchId);
  if(!eventMatch){if(Court.watchedGames().some(m=>m.id===msg.matchId))Court.refresh();return;}
  const previousStatus=eventMatch.status;
  const before=[liveScores[msg.matchId]?.score1??eventMatch.firstTeamScore,liveScores[msg.matchId]?.score2??eventMatch.secondTeamScore];
  // Update live scores state
  if(!liveScores[msg.matchId]) liveScores[msg.matchId] = {ticker:[], isLive:true};
  const ls = liveScores[msg.matchId];
  ls.isLive = msg.started && !msg.ended;
  ls.ended = msg.ended;
  if(msg.score1 !== undefined) {ls.score1 = msg.score1; ls.score2 = msg.score2;}
  if(msg.quarter) ls.quarter = msg.quarter;
  if(msg.time) ls.time = msg.time;
  // Mark match as ended in allMatches
  if(msg.ended) {
    eventMatch.status='FINISHED';
    eventMatch.firstTeamScore=ls.score1??eventMatch.firstTeamScore;
    eventMatch.secondTeamScore=ls.score2??eventMatch.secondTeamScore;
  } else if(msg.started) {
    eventMatch.status='LIVE';
    eventMatch.firstTeamScore=ls.score1??eventMatch.firstTeamScore;
    eventMatch.secondTeamScore=ls.score2??eventMatch.secondTeamScore;
  }

  // Add ticker event
  if(msg.action) {
    ls.ticker.push({time: msg.time || '', text: msg.action});
    if(ls.ticker.length > 20) ls.ticker.shift();
  }

  SKL.liveUpdate(previousStatus!==eventMatch.status);
  if(document.body.dataset.view==='live')renderLiveTab();
  Court.score(msg,before);

  // Update score in live tab if visible
  // Kartica ima rezultat v dveh vrsticah (lscore-ID-1 / -2)
  [[1,msg.score1],[2,msg.score2]].forEach(([k,v])=>{
    const el=document.getElementById('lscore-'+msg.matchId+'-'+k);
    if(!el||v===undefined||String(v)===el.textContent)return;
    el.textContent=v;
    el.classList.add('score-updated','num-pop');
    setTimeout(()=>el.classList.remove('score-updated','num-pop'),500);
  });

  // Update match card in TEKME tab
  const card = document.getElementById('mc-' + msg.matchId);
  if (card) {
    card.classList.add('live');
    const scoreEl2 = card.querySelector('.mc-score');
    if (scoreEl2 && msg.score1 !== undefined) {
      scoreEl2.textContent = `${msg.score1} : ${msg.score2}`;
      scoreEl2.style.color = '#22c55e';
    }
  }

  // Update overlay if open
  if (liveMatchId === msg.matchId) {
    const el = document.getElementById('mo-score');
    if (el && msg.score1 !== undefined) el.textContent = `${msg.score1} : ${msg.score2}`;
    // Kdor odpre tekmo PRED zacetkom, dobi okno brez zivega boxscorea — takrat
    // isLive se ni veljal in zavihek sploh ni bil izrisan. Ob prvem zivem
    // rezultatu okno enkrat osvezimo, da zavihek nastane.
    if (msg.ended && previousStatus!=='FINISHED') {
      if(liveBoxTimer){clearInterval(liveBoxTimer);liveBoxTimer=null;}
      if(pbpRefreshTimer){clearInterval(pbpRefreshTimer);pbpRefreshTimer=null;}
      window._moTiho=true;
      openMatch(msg.matchId);
    } else if (msg.started && !msg.ended && !liveBoxTimer && !window._moLiveRerendered) {
      window._moLiveRerendered = true;
      // Okno je ze odprto — osvezimo vsebino, ne odigramo znova vstopa.
      window._moTiho = true;
      try{ openMatch(msg.matchId); }catch(e){}
    }
  }
}

// Auto-refresh live tab every 30 seconds when on live tab
function startLiveRefresh() {
  if(liveRefreshTimer) clearInterval(liveRefreshTimer);
  liveRefreshTimer = setInterval(() => {
    const liveTab = document.getElementById('tab-live');
    if(liveTab && liveTab.classList.contains('active')) {
      renderLiveTab();
    }
  }, 30000);
}

// ═══════════════════════════════════════
// ATTENDANCE
// ═══════════════════════════════════════
let attMode = 'avg';

function setAttMode(m) {
  attMode = m;
  document.getElementById('att-avg-btn').classList.toggle('active', m==='avg');
  document.getElementById('att-tot-btn').classList.toggle('active', m==='total');
  renderAttendance();
}

// ═══════════════════════════════════════
// PLAYER COMPARISON
// ═══════════════════════════════════════
let compareIdx1 = -1, compareIdx2 = -1;

function renderPlayerCompare() {
  const wrap = document.getElementById('compare-wrap');
  if(!wrap) return;

  const statFields = [
    {key:F.toc, label:'Točke',    color:'#f97316', computed:false},
    {key:F.nap, label:'Sk.skupaj',color:'#22c55e', computed:true},
    {key:F.pod, label:'Asistence',color:'#a855f7', computed:false},
    {key:F.sto, label:'STL',      color:'#fbbf24', computed:false},
    {key:F.blk, label:'BLK',      color:'#60a5fa', computed:false},
    {key:F.izg, label:'Izg.žoge', color:'#ef4444', computed:false},
    {key:F.efe, label:'EFE',      color:'#10b981', computed:false},
  ];

  function avg(p, key, computed) {
    if(!p||!p[F.T]) return 0;
    if(computed) return ((p[F.nap]||0)+(p[F.obr]||0))/p[F.T];
    return (p[key]||0)/p[F.T];
  }

  const qualified = P.filter(p => p[F.T] >= 3);

  // League max per stat
  const leagueMax = {};
  statFields.forEach(f => {
    const vals = qualified.map(p => avg(p, f.key, f.computed));
    leagueMax[f.key+(f.computed?'_c':'')] = Math.max(...vals, 0.01);
  });

  // Find similar players (Euclidean distance)
  function findSimilar(pIdx) {
    if(pIdx < 0) return [];
    const p = P[pIdx];
    if(!p) return [];
    const norm = p2 => statFields.map(f => {
      const mx = leagueMax[f.key+(f.computed?'_c':'')] || 1;
      return avg(p2, f.key, f.computed) / mx;
    });
    const v1 = norm(p);
    return qualified
      .map((p2,i) => {
        const pi = P.indexOf(p2);
        if(pi === pIdx) return null;
        const v2 = norm(p2);
        const dist = Math.sqrt(v1.reduce((s,x,j) => s+(x-v2[j])**2, 0));
        return {pi, dist};
      })
      .filter(Boolean)
      .sort((a,b) => a.dist-b.dist)
      .slice(0,5);
  }

  const teams = [...new Set(P.map(p=>p[F.team]))].sort();
  const team1 = window._cmpTeam1||'';
  const team2 = window._cmpTeam2||'';
  const p1 = compareIdx1>=0?P[compareIdx1]:null;
  const p2 = compareIdx2>=0?P[compareIdx2]:null;
  const c1 = p1?(TEAM_COLORS[p1[F.team]]||'#f97316'):'#f97316';
  const c2 = p2?(TEAM_COLORS[p2[F.team]]||'#3b82f6'):'#3b82f6';

  function teamOpts(sel) {
    return '<option value="">— Izberi klub —</option>'+
      teams.map(t=>`<option value="${t}" ${sel===t?'selected':''}>${t}</option>`).join('');
  }
  function playerOpts(team, selIdx) {
    if(!team) return '<option value="-1">— Igralec —</option>';
    const players = P.map((p,i)=>({p,i}))
      .filter(({p})=>p[F.team]===team)
      .sort((a,b)=>b.p[F.toc]/Math.max(b.p[F.T],1)-a.p[F.toc]/Math.max(a.p[F.T],1));
    return '<option value="-1">— Izberi igralca —</option>'+
      players.map(({p,i})=>
        `<option value="${i}" ${i===selIdx?'selected':''}>${p[F.name]} (${(p[F.toc]/Math.max(p[F.T],1)).toFixed(1)} pts)</option>`
      ).join('');
  }

  // Similar players
  const similar = compareIdx1>=0?findSimilar(compareIdx1):[];
  const similarHtml = similar.length&&p1?`
    <div style="margin-top:20px">
      <div style="font-family:var(--fh);font-size:.75rem;letter-spacing:.06em;color:var(--mut);margin-bottom:10px">
        🔍 NAJBOLJ PODOBNI KOT ${p1[F.name]}
      </div>
      <div style="display:flex;flex-wrap:wrap;gap:8px">
        ${similar.map(({pi,dist})=>{
          const sp=P[pi];
          const sc=TEAM_COLORS[sp[F.team]]||'#888';
          const match=Math.max(0,Math.round((1-dist/3)*100));
          return `<div onclick="compareIdx2=${pi};window._cmpTeam2='${sp[F.team]}';renderPlayerCompare()"
            style="background:var(--card2);border:1px solid var(--border2);border-radius:10px;padding:10px 14px;cursor:pointer;transition:all .18s;min-width:130px"
            onmouseover="this.style.borderColor='${sc}'" onmouseout="this.style.borderColor='var(--border2)'">
            <div style="font-size:.8rem;font-weight:600;color:${sc}">${sp[F.name]}</div>
            <div style="font-size:.6875rem;color:var(--mut)">${TEAM_SHORT[sp[F.team]]||sp[F.team]}</div>
            <div style="font-size:.7rem;color:var(--green);margin-top:4px;font-family:var(--fh)">${match}% ujemanje</div>
          </div>`;
        }).join('')}
      </div>
    </div>`:'' ;

  // Radar SVG
  function radarSvg(rp1,rp2){
    if(!rp1&&!rp2)return '';
    const W=280,H=260,cx=W/2,cy=H/2,r=95,n=statFields.length;
    const angle=i=>(i/n)*Math.PI*2-Math.PI/2;
    let svg=`<svg viewBox="0 0 ${W} ${H}" style="width:100%;max-width:300px">`;
    [0.25,0.5,0.75,1].forEach(frac=>{
      const pts=statFields.map((_,i)=>{const a=angle(i);return `${cx+Math.cos(a)*r*frac},${cy+Math.sin(a)*r*frac}`;}).join(' ');
      svg+=`<polygon points="${pts}" fill="none" stroke="rgba(255,255,255,.08)" stroke-width="1"/>`;
    });
    statFields.forEach((_,i)=>{
      const a=angle(i);
      svg+=`<line x1="${cx}" y1="${cy}" x2="${cx+Math.cos(a)*r}" y2="${cy+Math.sin(a)*r}" stroke="rgba(255,255,255,.12)" stroke-width="1"/>`;
      const lx=cx+Math.cos(a)*(r+14),ly=cy+Math.sin(a)*(r+14);
      svg+=`<text x="${lx}" y="${ly}" text-anchor="middle" dominant-baseline="middle" fill="#888" font-size="9">${statFields[i].label}</text>`;
    });
    [[rp1,'#f97316'],[rp2,'#3b82f6']].forEach(([p,color])=>{
      if(!p)return;
      const pts=statFields.map((sf,i)=>{
        const mx=leagueMax[sf.key+(sf.computed?'_c':'')]||1;
        const frac=Math.min(avg(p,sf.key,sf.computed)/mx,1);
        const a=angle(i);
        return (cx+Math.cos(a)*r*frac).toFixed(1)+','+(cy+Math.sin(a)*r*frac).toFixed(1);
      }).join(' ');
      svg+=`<polygon points="${pts}" fill="${color}" fill-opacity="0.3" stroke="${color}" stroke-width="2" stroke-linejoin="round"/>`;
      statFields.forEach((sf,i)=>{
        const mx=leagueMax[sf.key+(sf.computed?'_c':'')]||1;
        const frac=Math.min(avg(p,sf.key,sf.computed)/mx,1);
        const a=angle(i);
        svg+=`<circle cx="${(cx+Math.cos(a)*r*frac).toFixed(1)}" cy="${(cy+Math.sin(a)*r*frac).toFixed(1)}" r="3" fill="${color}"/>`;
      });
    });
    return svg+'</svg>';
  }

  function statBar(label,a1,a2,key,computed,col1,col2){
    const mx=leagueMax[key+(computed?'_c':'')]||1;
    const p1pct=Math.min(a1/mx*100,100),p2pct=Math.min(a2/mx*100,100);
    const winner=a1>a2?'left':a2>a1?'right':'tie';
    const clr1=col1||c1||'#f97316';
    const clr2=col2||c2||'#3b82f6';
    return `<div style="margin-bottom:10px">
      <div style="text-align:center;font-size:.6875rem;color:var(--mut);margin-bottom:4px">${label}</div>
      <div style="display:flex;align-items:center;gap:8px">
        <div style="flex:1;display:flex;justify-content:flex-end;align-items:center;gap:6px">
          <span style="font-size:.78rem;font-weight:${winner==='left'?700:500};color:${winner==='left'?clr1:'var(--sub)'}">${a1.toFixed(1)}</span>
          <div style="flex:1;height:10px;border-radius:4px 0 0 4px;overflow:hidden;background:rgba(255,255,255,.06);position:relative">
            <div class="ct-compare" style="transform-origin:right;position:absolute;right:0;top:0;height:100%;width:${p1pct}%;background:${clr1};opacity:${winner==='left'?1:.5};border-radius:4px 0 0 4px"></div>
          </div>
        </div>
        <div style="width:4px;height:20px;background:var(--border);flex-shrink:0;border-radius:2px"></div>
        <div style="flex:1;display:flex;align-items:center;gap:6px">
          <div style="flex:1;height:10px;border-radius:0 4px 4px 0;overflow:hidden;background:rgba(255,255,255,.06);position:relative">
            <div class="ct-compare" style="transform-origin:left;position:absolute;left:0;top:0;height:100%;width:${p2pct}%;background:${clr2};opacity:${winner==='right'?1:.5};border-radius:0 4px 4px 0"></div>
          </div>
          <span style="font-size:.78rem;font-weight:${winner==='right'?700:500};color:${winner==='right'?clr2:'var(--sub)'}">${a2.toFixed(1)}</span>
        </div>
      </div>
    </div>`;
  }

  const statBars = p1||p2?statFields.map(f=>{
    const a1=avg(p1,f.key,f.computed),a2=avg(p2,f.key,f.computed);
    return statBar(f.label,a1,a2,f.key,f.computed,c1,c2);
  }).join(''):'';

  wrap.innerHTML=`
    <div style="display:grid;grid-template-columns:minmax(0,1fr) minmax(0,1fr);gap:12px;margin-bottom:16px">
      <div style="display:flex;flex-direction:column;gap:6px">
        <select onchange="window._cmpTeam1=this.value;compareIdx1=-1;renderPlayerCompare()"
          style="background:var(--card2);border:1px solid rgba(249,115,22,.4);color:#f97316;border-radius:8px;padding:8px;font-size:.8rem">
          ${teamOpts(team1)}
        </select>
        <select onchange="compareIdx1=parseInt(this.value);renderPlayerCompare()"
          style="background:var(--card2);border:1px solid var(--border2);color:var(--text);border-radius:8px;padding:8px;font-size:.8rem"
          ${!team1?'disabled':''}>
          ${playerOpts(team1,compareIdx1)}
        </select>
      </div>
      <div style="display:flex;flex-direction:column;gap:6px">
        <select onchange="window._cmpTeam2=this.value;compareIdx2=-1;renderPlayerCompare()"
          style="background:var(--card2);border:1px solid rgba(59,130,246,.4);color:#3b82f6;border-radius:8px;padding:8px;font-size:.8rem">
          ${teamOpts(team2)}
        </select>
        <select onchange="compareIdx2=parseInt(this.value);renderPlayerCompare()"
          style="background:var(--card2);border:1px solid var(--border2);color:var(--text);border-radius:8px;padding:8px;font-size:.8rem"
          ${!team2?'disabled':''}>
          ${playerOpts(team2,compareIdx2)}
        </select>
      </div>
    </div>
    ${p1||p2?`
    <div style="display:grid;grid-template-columns:1fr auto 1fr;gap:16px;align-items:center;margin-bottom:16px">
      <div style="text-align:center">
        ${p1?`<div style="display:flex;justify-content:center;margin-bottom:8px">${(()=>{const ph=playerPhotoUrl(p1[F.pid]);const ini=p1[F.name].split(' ').map(w=>w[0]).join('').slice(0,2);return ph?`<img src="${ph}" style="width:56px;height:64px;border-radius:12px;object-fit:cover;object-position:top center;border:2px solid ${c1}" onerror="this.outerHTML='<div style=&quot;width:56px;height:64px;border-radius:12px;background:${c1}33;color:${c1};display:flex;align-items:center;justify-content:center;font-weight:800;font-family:var(--fh)&quot;>${ini}</div>'">`:`<div style="width:56px;height:64px;border-radius:12px;background:${c1}33;color:${c1};display:flex;align-items:center;justify-content:center;font-weight:800;font-family:var(--fh)">${ini}</div>`;})()}</div><div style="font-size:1.1rem;font-weight:700;color:${c1}">${p1[F.name]}</div>
        <div style="font-size:.75rem;padding:2px 8px;background:${c1}22;color:${c1};border-radius:20px;display:inline-block;margin-top:3px">${TEAM_SHORT[p1[F.team]]||p1[F.team]}</div>
        <div style="font-size:.6875rem;color:var(--mut);margin-top:3px">${nTekem(p1[F.T])} · ${(p1[F.toc]/Math.max(p1[F.T],1)).toFixed(1)} pts</div>`:'<div style="color:var(--mut);font-size:.8rem">Izberi igralca</div>'}
      </div>
      <div style="text-align:center">${radarSvg(p1,p2)}</div>
      <div style="text-align:center">
        ${p2?`<div style="display:flex;justify-content:center;margin-bottom:8px">${(()=>{const ph=playerPhotoUrl(p2[F.pid]);const ini=p2[F.name].split(' ').map(w=>w[0]).join('').slice(0,2);return ph?`<img src="${ph}" style="width:56px;height:64px;border-radius:12px;object-fit:cover;object-position:top center;border:2px solid ${c2}" onerror="this.outerHTML='<div style=&quot;width:56px;height:64px;border-radius:12px;background:${c2}33;color:${c2};display:flex;align-items:center;justify-content:center;font-weight:800;font-family:var(--fh)&quot;>${ini}</div>'">`:`<div style="width:56px;height:64px;border-radius:12px;background:${c2}33;color:${c2};display:flex;align-items:center;justify-content:center;font-weight:800;font-family:var(--fh)">${ini}</div>`;})()}</div><div style="font-size:1.1rem;font-weight:700;color:${c2}">${p2[F.name]}</div>
        <div style="font-size:.75rem;padding:2px 8px;background:${c2}22;color:${c2};border-radius:20px;display:inline-block;margin-top:3px">${TEAM_SHORT[p2[F.team]]||p2[F.team]}</div>
        <div style="font-size:.6875rem;color:var(--mut);margin-top:3px">${nTekem(p2[F.T])} · ${(p2[F.toc]/Math.max(p2[F.T],1)).toFixed(1)} pts</div>`:'<div style="color:var(--mut);font-size:.8rem">Izberi igralca</div>'}
      </div>
    </div>
    <div style="background:var(--card2);border-radius:12px;padding:14px 16px;border:1px solid var(--border)">${statBars}</div>`
    :'<div class="empty">Izberi klub in igralca za primerjavo</div>'}
    ${similarHtml}`;
}

// ═══════════════════════════════════════
// TEAM FORM (rolling average)
// ═══════════════════════════════════════
let _attScope='liga';
function setAttScope(s){
  _attScope=s;
  document.getElementById('att-scope-liga').classList.toggle('active',s==='liga');
  document.getElementById('att-scope-all').classList.toggle('active',s==='all');
  renderAttendance();
}
// Zbere tekme iz VSEH lig (iz predpomnilnika) — za primerjavo obiska med ligami
async function getAllLeaguesMatches(){
  const all=[];
  for(const [key,lg] of Object.entries(LEAGUES)){
    let matches=null;
    if(key===currentLeague && allMatches.length){
      matches=allMatches;
    } else {
      try{
        const resp=await fetch(lg.statsUrl,{cache:'no-cache'});
        if(resp.ok) matches=(await resp.json()).allMatches||[];
      }catch(e){}
    }
    if(matches){
      matches.forEach(m=>all.push({...m,_league:lg.short,_leagueColor:lg.color}));
    }
  }
  return all;
}

async function renderAttendance(){
  if(!allMatches.length)return;

  // Vir tekem: ta liga ali vse lige
  const wrapEl=document.getElementById('obisk-wrap');
  if(_attScope==='all'&&wrapEl){wrapEl.innerHTML='<div class="empty">Nalagam vse lige…</div>';}
  const srcMatches = _attScope==='all' ? await getAllLeaguesMatches() : allMatches;

  const attTeamSel = document.getElementById('att-team-filter');
  // Pri 'vse lige' skrij team filter (ni smiseln), sicer napolni
  const teamFilterWrap = attTeamSel;
  if(_attScope==='all'){
    if(attTeamSel)attTeamSel.style.display='none';
  } else {
    if(attTeamSel){
      attTeamSel.style.display='';
      if(attTeamSel.options.length <= 1){
        const homeTeams = [...new Set(allMatches.filter(m=>m.status==='FINISHED'&&m.attendance>0)
          .map(m=>m.firstTeamName))].sort();
        homeTeams.forEach(t=>{const o=document.createElement('option');o.value=o.textContent=t;attTeamSel.appendChild(o);});
      }
    }
  }
  const teamFilter = _attScope==='all' ? '' : (attTeamSel?.value||'');
  const wrap = document.getElementById('obisk-wrap');
  if(!wrap) return;

  // Phase filter
  const pfPhases=['Četrtfinale','Polfinale','Finale','Osmina finala','Liga za obstanek'];
  const finished = srcMatches.filter(m=>{
    if(m.status!=='FINISHED'||!m.attendance) return false;
    const ph=m.competitions?.[0]?.competitionPhaseName||'';
    if(attPhase==='rd') return !pfPhases.includes(ph);
    if(attPhase==='playoff') return pfPhases.includes(ph);
    return true;
  });
  if(!finished.length){wrap.innerHTML='<div class="empty">Ni podatkov o obisku</div>';return;}

  // === LIGA DATA (always shown) ===
  const totalAtt = finished.reduce((s,m)=>s+m.attendance,0);
  const avgAtt = Math.round(totalAtt/finished.length);
  const maxSingle = finished.reduce((max,m)=>m.attendance>max.attendance?m:max, finished[0]);

  // Trend po krogih
  const byRound={};
  finished.forEach(m=>{
    if(!byRound[m.round])byRound[m.round]={total:0,count:0};
    byRound[m.round].total+=m.attendance;byRound[m.round].count++;
  });
  const rounds = Object.entries(byRound).sort((a,b)=>a[0]-b[0]);
  const maxRAvg = Math.max(...rounds.map(([,d])=>d.total/d.count));
  const trendBars = rounds.map(([r,d])=>{
    const avg=Math.round(d.total/d.count);
    const pct=Math.round(avg/maxRAvg*100);
    return `<div class="att-trend-bar" style="height:${pct}%;background:var(--acc)" title="K${r}: ${avg} povp."></div>`;
  }).join('');

  // Top 10 tekem
  const topGames = [...finished].sort((a,b)=>b.attendance-a.attendance).slice(0,10);
  const topHtml = topGames.map((m,i)=>{
    const tc = TEAM_COLORS[normalizeTeamName(m.firstTeamName)]||'#888';
    const date = new Date(m.dateTime).toLocaleDateString('sl',{day:'numeric',month:'short',year:'2-digit'});
    const pct = Math.round(m.attendance/topGames[0].attendance*100);
    return `<div style="display:flex;align-items:center;gap:10px;padding:10px 0;border-bottom:1px solid rgba(255,255,255,.04)">
      <span style="color:var(--mut);width:20px;font-size:.8rem;font-family:var(--fs);font-weight:700">${i+1}.</span>
      ${teamLogoHtml(m.firstTeamName,24)}${teamLogoHtml(m.secondTeamName,24)}
      <div style="flex:1">
        <div style="font-weight:600;font-size:.82rem;color:${tc}">${m.firstTeamName} vs ${m.secondTeamName}</div>
        <div style="font-size:.6875rem;color:var(--mut)">${date} · K${m.round}${m._league?` · <span style="color:${m._leagueColor||'var(--acc)'};font-weight:700">${m._league}</span>`:''}</div>
      </div>
      <div style="width:100px;height:5px;background:rgba(255,255,255,.06);border-radius:3px;overflow:hidden">
        <div style="width:${pct}%;height:100%;background:${tc};border-radius:3px"></div>
      </div>
      <span style="font-family:var(--fh);color:${tc};font-weight:700;min-width:44px;text-align:right">${m.attendance.toLocaleString()}</span>
    </div>`;
  }).join('');

  // Per team avg
  const byTeam={};
  finished.forEach(m=>{
    if(!byTeam[m.firstTeamName])byTeam[m.firstTeamName]={total:0,count:0};
    byTeam[m.firstTeamName].total+=m.attendance;byTeam[m.firstTeamName].count++;
  });
  const teamRows = Object.entries(byTeam)
    .map(([t,d])=>({t,avg:Math.round(d.total/d.count),count:d.count}))
    .sort((a,b)=>b.avg-a.avg);
  const maxTeamAvg = teamRows[0]?.avg||1;
  const teamHtmlList = teamRows.map((td,i)=>{
    const tc=TEAM_COLORS[td.t]||'#888';
    const pct=Math.round(td.avg/maxTeamAvg*100);
    const isSelected = td.t===teamFilter;
    return `<div style="display:flex;align-items:center;gap:10px;padding:8px 0;border-bottom:1px solid rgba(255,255,255,.04);cursor:pointer;${isSelected?'background:rgba(255,255,255,.04);border-radius:8px;padding-left:6px':''}"
      onclick="document.getElementById('att-team-filter').value='${td.t}';renderAttendance()">
      <span style="color:var(--mut);width:20px;font-size:.8rem">${i+1}.</span>
      <span style="flex:1;font-weight:600;color:${tc};font-size:.85rem">${td.t}</span>
      <div style="width:120px;height:5px;background:rgba(255,255,255,.06);border-radius:3px;overflow:hidden">
        <div style="width:${pct}%;height:100%;background:${tc};border-radius:3px"></div>
      </div>
      <span style="font-family:var(--fh);color:${tc};font-weight:700;min-width:44px;text-align:right">${td.avg.toLocaleString()}</span>
      <span style="font-size:.6875rem;color:var(--mut);min-width:60px;text-align:right">${nTekem(td.count)}</span>
    </div>`;
  }).join('');

  const ligaHtml = `
    <div style="display:flex;gap:12px;flex-wrap:wrap;margin-bottom:20px">
      <div class="ts"><div class="tsv" style="color:var(--acc)">${avgAtt.toLocaleString()}</div><div class="tsl">Povprečje/tekmo</div></div>
      <div class="ts"><div class="tsv" style="color:var(--acc)">${totalAtt.toLocaleString()}</div><div class="tsl">Skupaj gledalcev</div></div>
      <div class="ts"><div class="tsv" style="color:var(--acc)">${maxSingle.attendance.toLocaleString()}</div><div class="tsl">Rekord tekme</div></div>
    </div>
    <div style="margin-bottom:20px">
      <div style="font-family:var(--fh);font-size:.72rem;color:var(--mut);letter-spacing:.06em;margin-bottom:8px">TREND PO KROGIH</div>
      <div class="att-trend">${trendBars}</div>
    </div>
    <div style="margin-bottom:20px">
      <div style="font-family:var(--fh);font-size:.72rem;color:var(--mut);letter-spacing:.06em;margin-bottom:10px">TOP 10 TEKEM PO OBISKU</div>
      ${topHtml}
    </div>
    <div>
      <div style="font-family:var(--fh);font-size:.72rem;color:var(--mut);letter-spacing:.06em;margin-bottom:10px">POVPREČNI OBISK PO EKIPAH (klikni za podrobnosti)</div>
      ${teamHtmlList}
    </div>`;

  // === TEAM PANEL (shown on top if filter selected) ===
  let teamDetailHtml = '';
  if(teamFilter && byTeam[teamFilter]){
    const tc = TEAM_COLORS[teamFilter]||'var(--acc)';
    const homeMs = finished.filter(m=>m.firstTeamName===teamFilter).sort((a,b)=>a.round-b.round);
    const teamAvg = Math.round(byTeam[teamFilter].total/byTeam[teamFilter].count);
    const teamMax = Math.max(...homeMs.map(m=>m.attendance));
    const teamMin = Math.min(...homeMs.map(m=>m.attendance));

    // Bar chart
    const W=540,H=90,pad=35;
    const bW = Math.max(14,Math.floor((W-pad*2)/homeMs.length-3));
    const bars = homeMs.map((m,i)=>{
      const bh=Math.round((m.attendance/teamMax)*(H-16));
      const x=pad+i*(W-pad*2)/homeMs.length;
      return `<rect x="${x}" y="${H-bh}" width="${bW}" height="${bh}" fill="${tc}" opacity="0.75" rx="2"/>
        <text x="${x+bW/2}" y="${H+12}" text-anchor="middle" fill="#666" font-size="8.5">K${m.round}</text>
        <text x="${x+bW/2}" y="${H-bh-4}" text-anchor="middle" fill="#aaa" font-size="8">${m.attendance}</text>`;
    }).join('');
    const avgY=H-Math.round((teamAvg/teamMax)*(H-16));
    const trendSvg=`<svg viewBox="0 0 ${W} ${H+20}" style="width:100%;max-width:600px;margin:10px 0 14px">
      ${bars}
      <line x1="${pad}" y1="${avgY}" x2="${W-pad}" y2="${avgY}" stroke="rgba(255,255,255,.2)" stroke-width="1" stroke-dasharray="4,3"/>
      <text x="${W-pad+4}" y="${avgY+4}" fill="rgba(255,255,255,.35)" font-size="8">avg</text>
    </svg>`;

    const rows=homeMs.map(m=>{
      const date=new Date(m.dateTime).toLocaleDateString('sl',{day:'numeric',month:'short'});
      const diff=m.attendance-teamAvg;
      return `<tr>
        <td style="color:var(--mut)">K${m.round}</td>
        <td style="color:var(--mut);font-size:.7rem">${date}</td>
        <td>vs <b>${TEAM_SHORT[m.secondTeamName]||m.secondTeamName}</b></td>
        <td style="font-weight:700;color:${tc};font-family:var(--fh)">${m.attendance.toLocaleString()}</td>
        <td style="font-size:.7rem;color:${diff>=0?'#22c55e':'#ef4444'}">${diff>=0?'+':''}${diff.toLocaleString()}</td>
      </tr>`;
    }).join('');

    teamDetailHtml=`
      <div style="background:var(--card2);border:2px solid ${tc}30;border-radius:14px;padding:16px;margin-bottom:20px">
        <div style="font-family:var(--fh);font-size:.75rem;letter-spacing:.08em;color:${tc};margin-bottom:12px">
          👥 OBISK — ${teamFilter}
        </div>
        <div style="display:flex;gap:12px;flex-wrap:wrap;margin-bottom:10px">
          <div class="ts"><div class="tsv" style="color:${tc}">${teamAvg.toLocaleString()}</div><div class="tsl">Povprečje</div></div>
          <div class="ts"><div class="tsv">${teamMax.toLocaleString()}</div><div class="tsl">Rekord</div></div>
          <div class="ts"><div class="tsv">${teamMin.toLocaleString()}</div><div class="tsl">Min</div></div>
          <div class="ts"><div class="tsv">${homeMs.length}</div><div class="tsl">Domačih tekem</div></div>
        </div>
        ${trendSvg}
        <div style="overflow-x:auto;border-radius:8px;border:1px solid var(--border)">
          <table class="standings-table">
            <thead><tr><th>K</th><th>Datum</th><th>Tekma</th><th style="color:${tc}">Gledalci</th><th>vs avg</th></tr></thead>
            <tbody>${rows}</tbody>
          </table>
        </div>
      </div>`;
  }

  wrap.innerHTML = teamDetailHtml + ligaHtml;
}

// ═══════════════════════════════════════════════════
// MATCHES TAB
// ═══════════════════════════════════════════════════
// ═══════════════════════════════════════════════════
// LEADERS TAB
// ═══════════════════════════════════════════════════
// ═══════════════════════════════════════════════════
// AGE TAB
// ═══════════════════════════════════════════════════
// ═══════════════════════════════════════════════════
// SEARCH
// ═══════════════════════════════════════════════════
// ═══════════════════════════════════════════════════
// NERD STATS
// ═══════════════════════════════════════════════════

function setNerdView(v){
  nerdView=v;
  ['clutch','quarters','karta','peterke','shots','runs','turnovers','rebounds','bff'].forEach(x=>{
    const b=document.getElementById('nerd-'+x+'-btn');
    if(b)b.classList.toggle('active',x===v);
  });
  // na telefonu je vrstica gumbov daljša od zaslona: izbrani naj bo viden
  document.getElementById('nerd-'+v+'-btn')?.scrollIntoView({inline:'center',block:'nearest',behavior:'smooth'});
  const sel=document.getElementById('nerd-min-sel');
  if(sel)sel.style.display=v==='karta'||v==='peterke'?'none':'';
  renderNerd();
}

// FIBA podaljske stevilci znova od 1 (period:1, periodType:'OVERTIME'), ne
// kot 5. Brez tega so se dogodki podaljska steli v prvo cetrtino — v seznamu
// play-by-play, nerd Cetrtinah, clutchu (ki gleda period>=4), nizih in okvirju
// po cetrtinah. Tu jih enkrat prestevilcimo: podaljsek 1 -> 5, 2 -> 6 ...
function _bxNormPeriode(ev){
  if(!ev||!ev.length||!ev.some(e=>e&&e.periodType==='OVERTIME')) return ev;
  const out=ev.map(e=>(e&&e.periodType==='OVERTIME')?Object.assign({},e,{period:4+(+e.period||1),periodType:'OVERTIME_N'}):e);
  if(ev._ura) out._ura=ev._ura;
  return out;
}
function processPbp(d){
  pbpData = {};
  // pbpLoaded postavimo tudi ob prazni datoteki: sicer je zavihek obtical na
  // "Nalagam PBP..." in ni bilo razvidno, ali se nalaga ali podatkov ni.
  if(d && d.pbp){
    Object.entries(d.pbp).forEach(([id,evts])=>{
      pbpData[parseInt(id)] = {pbp: _bxNormPeriode(evts), matchId: parseInt(id)};
    });
  }
  pbpLoaded = true;
}

function loadPBPData(){
  const el=document.getElementById('nerd-status');
  if(el)el.textContent='⏳ Nalagam PBP...';
  fetch(seasonFileUrl(currentLeague+'_pbp'),{cache:'no-cache'})
    .then(r=>r.json())
    .then(d=>{
      processPbp(d);
      if(el)el.textContent='PBP naložen';
      renderNerd();
    }).catch(()=>{if(el)el.textContent='PBP ni dosegljiv';});
}

const shotEmoji={
  dunk:'🔥',drivinglayup:'🏃',layup:'🏃',reverselayup:'🏃',tipinlayup:'🤙',
  jumpshot:'🏀',pullupjumpshot:'🏀',stepbackjumpshot:'↩️',floatingjumpshot:'🌊',
  hookshot:'🪝',fadeaway:'⬅️',turnaroundjumpshot:'🔄',alleyoop:'🙌'
};

// ═══════════════════════════════════════════════════
// BFF — kdo komu podaja (Stockton–Malone)
// ═══════════════════════════════════════════════════
// PBP asistence ne nosi podatka, komu je bila podana. Povezavo je bilo treba
// ugotoviti iz zaporedja: dogodek "assist" ima TAKOJ ZA SABO zadet met iste
// ekipe ob isti uri (gt). Preverjeno na vseh tekmah obeh lig: 318 asistenc se
// tako poveze, 0 pa z dogodkom PRED seboj — pravilo je torej enoznacno.
//
// Priblizno vsaka deseta asistenca ostane brez para (v obeh ligah ~10 %):
// FIBA jih vcasih zapise med dva prosta meta, kjer zadetega meta iz igre ni.
// Teh ne stejemo in to tudi povemo v opombi pod lestvico — raje manj parov kot
// izmisljeni.
function computeBff(){
  const findPlayer=makePlayerFinder();
  const pairs={};        // "podajalecIdx>strelecIdx" -> {a, s, n, pts}
  let skupaj=0, brezPara=0;

  Object.values(pbpData).forEach(md=>{
    const ev=md.pbp||[];
    for(let i=0;i<ev.length;i++){
      const e=ev[i];
      if(e.actionType!=='assist') continue;
      skupaj++;
      const shot=ev[i+1];
      const ujema = shot && (shot.actionType==='2pt'||shot.actionType==='3pt')
                    && shot.success===1 && shot.tno===e.tno && shot.gt===e.gt;
      if(!ujema){ brezPara++; continue; }
      const a=findPlayer(e), s=findPlayer(shot);
      if(!a||!s||a.idx===s.idx){ brezPara++; continue; }
      const k=a.idx+'>'+s.idx;
      if(!pairs[k]) pairs[k]={a:a.idx,s:s.idx,n:0,pts:0};
      pairs[k].n++;
      pairs[k].pts += (shot.actionType==='3pt'?3:2);
    }
  });
  return {pairs, skupaj, brezPara};
}

function renderBff(){
  const {pairs,skupaj,brezPara}=computeBff();
  const list=Object.values(pairs).sort((x,y)=>y.n-x.n||y.pts-x.pts);
  if(!list.length) return '<div class="empty">Ni dovolj play-by-play podatkov za pare.</div>';

  const obratno=(a,s)=>(pairs[s+'>'+a]||{}).n||0;
  const max=list[0].n;
  const rows=list.slice(0,15).map((pr,r)=>{
    const pa=P[pr.a], ps=P[pr.s];
    if(!pa||!ps) return '';
    const tc=TEAM_COLORS[pa[F.team]]||'#888';
    const teamShort=TEAM_SHORT[pa[F.team]]||pa[F.team];
    const rk='<span class="rang'+(r===0?' prvi':'')+'">'+(r+1)+'</span>';
    const back=obratno(pr.a,pr.s);
    // Obojestranska naveza je redka in pove vec kot enosmerna — oznacimo jo.
    const vzajemno = back>0
      ? `<span class="bff-back" title="Toliko podaj v obratni smeri">↔ ${back} nazaj</span>` : '';
    return '<div class="nerd-row">'+
      '<div class="nerd-rank">'+rk+'</div>'+
      '<div class="nerd-info">'+
        '<div class="bff-pair">'+
          '<span class="nerd-name pname-link" onclick="showPlayer('+pr.a+')">'+pa[F.name]+'</span>'+
          '<span class="bff-arrow">→</span>'+
          '<span class="nerd-name pname-link" onclick="showPlayer('+pr.s+')">'+ps[F.name]+'</span>'+
        '</div>'+
        '<div class="nerd-team" style="color:'+tc+'">'+teamShort+' '+vzajemno+'</div>'+
        '<div class="nerd-bar-wrap"><div class="nerd-bar" style="width:'+Math.round(pr.n/max*100)+'%;background:#f472b6"></div></div>'+
      '</div>'+
      '<div class="nerd-right">'+
        '<div class="nerd-val" style="color:#f472b6">'+pr.n+' <small>podaj</small></div>'+
        '<div class="nerd-sub">'+pr.pts+' točk</div>'+
      '</div>'+
    '</div>';
  }).join('');

  const pct=skupaj?Math.round((skupaj-brezPara)/skupaj*100):0;
  return '<div class="nerd-card">'+
    '<div class="nerd-card-title" style="color:#f472b6">Kdo komu podaja</div>'+rows+
    '<div class="bff-note">Podajalec → strelec. Povezava je izpeljana iz '+
    'play-by-playa: asistenci sledi zadet met iste ekipe ob isti uri. '+
    'Povezanih '+(skupaj-brezPara)+' od '+skupaj+' asistenc ('+pct+' %); '+
    'ostalih FIBA ne zapiše tako, da bi se dalo ugotoviti prejemnika.</div>'+
  '</div>';
}

// Iskalnik igralca iz PBP dogodka — izvlecen iz computeNerdStats(), da ga
// uporablja tudi BFF. Ce bi vsak razdelek imel svojo kopijo, bi se pravila
// ujemanja imen scasoma razsla in isti igralec bi se v dveh razdelkih stel
// drugace. Vrne {p, idx} ali null.
function makePlayerFinder(){
  const normalizeKey=s=>s.toLowerCase()
    .replace(/[čć]/g,'c').replace(/š/g,'s').replace(/ž/g,'z').replace(/đ/g,'d')
    .replace(/[àáâã]/g,'a').replace(/[èéêë]/g,'e').replace(/[ìíîï]/g,'i')
    .replace(/[òóôõö]/g,'o').replace(/[ùúûü]/g,'u').replace(/ñ/g,'n');

  const nameMap={};
  P.forEach((p,idx)=>{
    const parts=p[F.name].split(/\s+/).filter(Boolean);
    const suffixes=new Set(['jr','sr','ii','iii','iv']);
    const keysToAdd=new Set();
    keysToAdd.add(normalizeKey(parts[parts.length-1]));
    const noSuffix=parts.filter(w=>!suffixes.has(w.toLowerCase()));
    if(noSuffix.length)keysToAdd.add(normalizeKey(noSuffix[noSuffix.length-1]));
    parts.forEach(w=>{if(w.length>2)keysToAdd.add(normalizeKey(w));});
    keysToAdd.forEach(k=>{if(!nameMap[k])nameMap[k]=[];if(!nameMap[k].find(x=>x.idx===idx))nameMap[k].push({p,idx});});
  });

  return function findPlayer(ev){
    if(!ev.familyName)return null;
    const rawName=ev.internationalFamilyName||ev.familyName||'';
    if(!rawName)return null;
    const suffixes=new Set(['jr','sr','ii','iii','iv']);
    const nameParts=rawName.split(/[\s-]+/).filter(Boolean);
    const keysToTry=[
      normalizeKey(rawName),
      ...nameParts.map(w=>normalizeKey(w)),
      normalizeKey(nameParts.filter(w=>!suffixes.has(w.toLowerCase())).join(' ')),
    ];
    let candidates=[];
    for(const k of keysToTry){candidates=nameMap[k]||[];if(candidates.length)break;}
    if(!candidates.length)return null;
    if(candidates.length===1)return candidates[0];
    const fi=(ev.internationalFirstName||ev.firstName||'')[0]||'';
    return candidates.find(c=>c.p[F.name][0].toLowerCase()===fi.toLowerCase())||candidates[0];
  };
}

function computeNerdStats(){
  const findPlayer=makePlayerFinder();

  const stats={};
  const scoringRuns=[];

  function isClutch(ev){
    if((ev.period||0)<4)return false;
    if(ev.periodType==='OVERTIME')return Math.abs(ev.lead||0)<=8;
    // POZOR: FIBA gt je PREOSTALI cas cetrtine, ne pretecen. Preverjeno na
    // vseh 88 cetrtinah obeh lig: gt pada od ~10:00 na zacetku do 00:00 ob
    // koncu, brez izjeme. Prejsnja koda je predpostavila nasprotno in iz gt
    // racunala "remaining = 600 - gt", s cimer je clutch zajemal prvih 48
    // sekund cetrte cetrtine namesto zadnjih treh minut. Pri tekmi
    // Perspektiva Ilirija 82:83 Krka je tako izpadel zmagoviti met.
    const parts=(ev.gt||'00:00').split(':');
    const preostalo=parseInt(parts[0]||0)*60+(parseFloat(parts[1]||0));
    return preostalo<=180&&Math.abs(ev.lead||0)<=5;
  }

  function initStats(idx){
    if(!stats[idx])stats[idx]={
      clutch:{pts:0,fgm:0,fga:0,W:0,L:0,tov:0,ast:0},
      quarters:{1:{pts:0},2:{pts:0},3:{pts:0},4:{pts:0}},
      shots:{drivinglayup:{a:0,m:0},jumpshot:{a:0,m:0},pullupjumpshot:{a:0,m:0},
             stepbackjumpshot:{a:0,m:0},floatingjumpshot:{a:0,m:0},hookshot:{a:0,m:0},
             layup:{a:0,m:0},reverselayup:{a:0,m:0},tipinlayup:{a:0,m:0},
             dunk:{a:0,m:0},alleyoop:{a:0,m:0},fadeaway:{a:0,m:0},
             turnaroundjumpshot:{a:0,m:0}},
      tovReasons:{badpass:0,ballhandling:0,travel:0,'3sec':0,offensive:0,other:0},
      rebounds:{offensive:0,defensive:0},
    };
  }

  Object.entries(pbpData).forEach(([matchId,{pbp}])=>{
    if(!pbp)return;
    const m=allMatches.find(x=>x.id===parseInt(matchId));

    // Scoring runs
    let run={tno:null,pts:0,start:null,period:null};
    pbp.forEach(ev=>{
      if(ev.actionType==='2pt'||ev.actionType==='3pt'||ev.actionType==='freethrow'){
        const pts=ev.actionType==='3pt'?3:ev.actionType==='2pt'?2:1;
        if(ev.success===1){
          if(run.tno===null||run.tno===ev.tno){
            run.tno=ev.tno;run.pts+=pts;if(!run.start)run.start=ev.gt;run.period=ev.period;
          } else {
            if(run.pts>=6)scoringRuns.push({...run,matchId:parseInt(matchId)});
            run={tno:ev.tno,pts,start:ev.gt,period:ev.period};
          }
        }
      }
    });
    if(run.pts>=6)scoringRuns.push({...run,matchId:parseInt(matchId)});

    pbp.forEach(ev=>{
      const found=findPlayer(ev);
      if(!found)return;
      const {idx}=found;
      initStats(idx);
      const s=stats[idx];
      const made=ev.success===1;
      const q=ev.period||1;

      if((ev.actionType==='2pt'||ev.actionType==='3pt')&&ev.subType){
        const st=ev.subType.toLowerCase();
        if(s.shots[st]){s.shots[st].a++;if(made)s.shots[st].m++;}
      }
      if(ev.actionType==='freethrow'&&made){if(s.quarters[q])s.quarters[q].pts+=1;}
      if((ev.actionType==='2pt'||ev.actionType==='3pt')&&made){
        const pts=ev.actionType==='3pt'?3:2;
        if(s.quarters[q])s.quarters[q].pts+=pts;
      }
      if(isClutch(ev)){
        if((ev.actionType==='2pt'||ev.actionType==='3pt'||ev.actionType==='freethrow')&&made){
          const pts=ev.actionType==='3pt'?3:ev.actionType==='2pt'?2:1;
          s.clutch.pts+=pts;
          // FGM samo za 2pt in 3pt (ne freethrow!)
          if(ev.actionType==='2pt'||ev.actionType==='3pt')s.clutch.fgm++;
        }
        if(ev.actionType==='2pt'||ev.actionType==='3pt')s.clutch.fga++;
        if(ev.actionType==='turnover')s.clutch.tov++;
        if(ev.actionType==='assist')s.clutch.ast++;
      }
      if(ev.actionType==='turnover'&&ev.subType){
        const sub=ev.subType;if(s.tovReasons[sub]!==undefined)s.tovReasons[sub]++;
      }
      if(ev.actionType==='rebound'){
        if(ev.subType==='offensive')s.rebounds.offensive++;
        else s.rebounds.defensive++;
      }
    });
  });

  scoringRuns.sort((a,b)=>b.pts-a.pts);
  return {stats,scoringRuns};
}

function mkCard(title,color,icon,entries,valFn,dispFn,subFn){
  const sorted=[...entries].sort((a,b)=>valFn(b[1])-valFn(a[1])).slice(0,10);
  const maxV=sorted.length?valFn(sorted[0][1]):1;
  const rows=sorted.filter(e=>valFn(e[1])>0).map(([idx,s],r)=>{
    const p=P[idx];if(!p)return '';
    const v=valFn(s);const tc=TEAM_COLORS[p[F.team]]||'#888';
    const teamShort=TEAM_SHORT[p[F.team]]||p[F.team];
    const rk='<span class="rang'+(r===0?' prvi':'')+'">'+(r+1)+'</span>';
    const barPct=maxV>0?Math.round(v/maxV*100):0;
    return '<div class="nerd-row">'+
      '<div class="nerd-rank">'+rk+'</div>'+
      '<div class="nerd-info">'+
        '<div class="nerd-name pname-link" onclick="showPlayer('+idx+')">'+p[F.name]+'</div>'+
        '<div class="nerd-team">'+teamShort+'</div>'+
        '<div class="nerd-bar-wrap"><div class="nerd-bar" style="width:'+barPct+'%;background:'+(r===0?'var(--acc)':'var(--sub)')+'"></div></div>'+
      '</div>'+
      '<div class="nerd-right">'+
        '<div class="nerd-val">'+dispFn(v,s)+'</div>'+
        (subFn?'<div class="nerd-sub">'+subFn(v,s)+'</div>':'')+
      '</div>'+
    '</div>';
  }).join('');
  return '<div class="nerd-card"><div class="nerd-card-title">'+title+'</div>'+
    (rows||'<div class="empty">Premalo podatkov</div>')+'</div>';
}

function renderClutch({stats}){
  const e=Object.entries(stats);
  // Doslej ni nikjer pisalo, kaj clutch sploh meri — razred .clutch-def je bil
  // v slogu, a neuporabljen. Brez tega je stevilka brez pomena.
  return '<div class="clutch-def">⏱ <b>Clutch</b> = zadnje 3 minute 4. četrtine '+
    'pri razliki do 5 točk, in celotni podaljški pri razliki do 8 točk.</div>'+
    '<div class="nerd-grid">'+
    mkCard('Clutch točke','#ef4444','🎯',e,s=>s.clutch.pts,v=>v+' <small>pts</small>')+
    mkCard('Clutch FG%','#f97316','🏀',e.filter(([,s])=>s.clutch.fga>=3),
      s=>s.clutch.fga>0?Math.round(s.clutch.fgm/s.clutch.fga*100):0,v=>v+'%')+
    mkCard('Clutch asistence','#a855f7','🤝',e,s=>s.clutch.ast,v=>v)+
    mkCard('Clutch izgube','#60a5fa','❌',e,s=>s.clutch.tov,v=>v)+
  '</div>';
}

function renderQuarters({stats}){
  const e=Object.entries(stats);
  return '<div class="nerd-grid">'+
    [1,2,3,4].map(q=>
      mkCard('Q'+q+' točke','#'+['f97316','3b82f6','22c55e','ef4444'][q-1],'⏱',e,
        s=>s.quarters[q]?.pts||0,v=>v+' <small>pts</small>')
    ).join('')+
  '</div>';
}

function renderShotTypes({stats}){
  const e=Object.entries(stats);
  const types=[
    {k:'dunk',lbl:'Zabijanje 🔥',icon:'🔥',color:'#ef4444'},
    {k:'alleyoop',lbl:'Alley-oop',icon:'🙌',color:'#fbbf24'},
    {k:'drivinglayup',lbl:'Driving Layup',icon:'🏃',color:'#f97316'},
    {k:'stepbackjumpshot',lbl:'Step-back',icon:'↩️',color:'#a855f7'},
    {k:'floatingjumpshot',lbl:'Floater',icon:'🌊',color:'#3b82f6'},
    {k:'hookshot',lbl:'Hook Shot',icon:'🪝',color:'#10b981'},
    {k:'fadeaway',lbl:'Fadeaway',icon:'⬅️',color:'#c084fc'},
    {k:'jumpshot',lbl:'Jump Shot',icon:'🏀',color:'#60a5fa'},
    {k:'pullupjumpshot',lbl:'Pull-up',icon:'🏀',color:'#818cf8'},
    {k:'layup',lbl:'Layup',icon:'🎯',color:'#6ee7b7'},
    {k:'reverselayup',lbl:'Reverse Layup',icon:'🔄',color:'#86efac'},
    {k:'turnaroundjumpshot',lbl:'Turnaround',icon:'↕️',color:'#a78bfa'},
  ];
  const cards=types.map(t=>
    mkCard(t.lbl,t.color,t.icon,
      e.filter(([,s])=>s.shots[t.k]&&s.shots[t.k].m>=1),
      s=>s.shots[t.k]?.m||0,
      (v,s)=>v+' <small>'+Math.round((s.shots[t.k]?.m||0)/Math.max(s.shots[t.k]?.a||1,1)*100)+'%</small>')
  ).join('');
  return '<div class="nerd-grid">'+cards+'</div>';
}

function renderTurnovers({stats}){
  const e=Object.entries(stats);
  const types=[
    {k:'badpass',lbl:'Slaba podaja',color:'#ef4444',icon:'🎯'},
    {k:'ballhandling',lbl:'Vodenje (ballhandling)',color:'#f97316',icon:'💨'},
    {k:'travel',lbl:'Korakanje',color:'#a855f7',icon:'🚶'},
    {k:'3sec',lbl:'3 sekunde',color:'#34d399',icon:'⏱️'},
    {k:'offensive',lbl:'Ofenzivna napaka',color:'#fbbf24',icon:'💥'},
  ];
  const cards=types.map(t=>
    mkCard(t.lbl,t.color,t.icon,
      e.filter(([,s])=>(s.tovReasons[t.k]||0)>0),
      s=>s.tovReasons[t.k]||0,v=>v+' <small>izgub</small>')
  ).join('');
  const total=mkCard('Skupaj izgub','#ef4444','❌',
    e.filter(([,s])=>Object.values(s.tovReasons).reduce((a,b)=>a+b,0)>0),
    s=>Object.values(s.tovReasons).reduce((a,b)=>a+b,0),v=>v);
  return '<div class="nerd-grid">'+cards+total+'</div>';
}

function renderRebounds(){
  const minT=parseInt(document.getElementById('nerd-min-sel')?.value||5);
  const qual=P.map((_,i)=>i).filter(i=>P[i]&&P[i][F.T]>=minT);
  function mkRebCard(title,color,icon,getVal,subFn){
    const sorted=[...qual].sort((a,b)=>getVal(P[b])-getVal(P[a])).slice(0,10);
    const maxV=sorted.length?getVal(P[sorted[0]]):1;
    const rows=sorted.filter(i=>getVal(P[i])>0).map((i,r)=>{
      const p=P[i];const v=getVal(p);
      const tc=TEAM_COLORS[p[F.team]]||'#888';
      const teamShort=TEAM_SHORT[p[F.team]]||p[F.team];
      const rk='<span class="rang'+(r===0?' prvi':'')+'">'+(r+1)+'</span>';
      const barPct=maxV>0?Math.round(v/maxV*100):0;
      const sub=subFn?subFn(p):'';
      return '<div class="nerd-row">'+
        '<div class="nerd-rank">'+rk+'</div>'+
        '<div class="nerd-info">'+
          '<div class="nerd-name pname-link" onclick="showPlayer('+i+')">'+p[F.name]+'</div>'+
          '<div class="nerd-team" style="color:'+tc+'">'+teamShort+'</div>'+
          '<div class="nerd-bar-wrap"><div class="nerd-bar" style="width:'+barPct+'%;background:'+color+'"></div></div>'+
        '</div>'+
        '<div class="nerd-right">'+
          '<div class="nerd-val" style="color:'+color+'">'+(v/p[F.T]).toFixed(1)+' <small>avg</small></div>'+
          (sub?'<div class="nerd-sub">'+sub+'</div>':'')+
        '</div>'+
      '</div>';
    }).join('');
    return '<div class="nerd-card"><div class="nerd-card-title">'+title+'</div>'+
      (rows||'<div class="empty">Premalo podatkov</div>')+'</div>';
  }
  return '<div class="nerd-grid">'+
    mkRebCard('Skupaj skoki','#22c55e','💪',p=>p[F.nap]+p[F.obr],p=>`NAP: ${p[F.nap]} · OBR: ${p[F.obr]}`)+
    mkRebCard('Napadalni','#f97316','🏃',p=>p[F.nap],p=>`${p[F.nap]} skupaj`)+
    mkRebCard('Obrambni','#3b82f6','🛡️',p=>p[F.obr],p=>`${p[F.obr]} skupaj`)+
  '</div>';
}

function renderRuns({scoringRuns}){
  if(!scoringRuns.length)return '<div class="empty">Ni podatkov o scoring runih</div>';
  const items=scoringRuns.slice(0,15).map(r=>{
    const m=allMatches.find(x=>x.id===r.matchId);
    if(!m)return '';
    const teamName=r.tno===1?m.firstTeamName:m.secondTeamName;
    const color=TEAM_COLORS[normalizeTeamName(teamName)]||'#888';
    const qName={1:'Q1',2:'Q2',3:'Q3',4:'Q4'}[r.period]||'OT';
    const date=new Date(m.dateTime).toLocaleDateString('sl',{day:'numeric',month:'short'});
    const opp=r.tno===1?m.secondTeamName:m.firstTeamName;
    return '<div class="run-item">'+
      '<div class="run-score" style="color:'+color+'">'+r.pts+'-0</div>'+
      '<div class="run-meta">'+
        '<div style="font-weight:600;color:'+color+'">'+teamName+'</div>'+
        '<div class="run-game">vs '+opp+' · '+qName+' · '+date+'</div>'+
      '</div>'+
      '<div style="font-family:var(--fh);font-size:1.3rem;color:var(--mut)">K'+m.round+'</div>'+
    '</div>';
  }).join('');
  return '<div class="nerd-section-title">NAJVEČJI SCORING RUNS SEZONE</div>'+items;
}

// ═══ KARTA METOV (data/{liga}_meti.json, scripts/fetch_meti.py) ═══
// Lokacije metov iz FIBA LiveStats, 1. in 2. SKL. Datoteka se naloži šele, ko je
// karta odprta. Mere so uradne (FIBA): igrišče 28 x 15 m, obroč 1,575 m od
// osnovne črte, trojka 6,75 m, v kotih 0,9 m od stranske črte.
// Na karti je koš zgoraj in gledamo proti njemu, zato je levo igralčeva leva:
// FIBA šteje y od spodaj, kar pri košu na levi strani igrišča pomeni, da je
// večji y igralčeva desna.
const KM_KOS={L:1.575,W:7.5}, KM_VISINA=11.3, KM_R=0.72;
const KM_CONE=[['pod','Pod košem'],['srednja','Srednja razdalja'],['kot','Trojka iz kota'],['krilo','Trojka s krila'],['sredina','Trojka s sredine']];
function _kmCona(L,W,t){
  const dL=L-KM_KOS.L, dW=W-KM_KOS.W;
  if(t===2) return Math.hypot(dL,dW)<2.5?'pod':'srednja';
  if(L<3) return 'kot';
  return Math.abs(Math.atan2(dW,dL))<Math.PI/7?'sredina':'krilo';
}
// Šesterokotna mreža (koordinate v metrih na karti)
function _kmHex(x,y){
  const q=(Math.sqrt(3)/3*x-y/3)/KM_R, r=(2/3*y)/KM_R;
  let rx=Math.round(q), rz=Math.round(r), ry=Math.round(-q-r);
  const dx=Math.abs(rx-q), dz=Math.abs(rz-r), dy=Math.abs(ry+q+r);
  if(dx>dy&&dx>dz)rx=-ry-rz; else if(dy<=dz)rz=-rx-ry;
  return rx+','+rz;
}
function _kmHexSredina(k){
  const [q,r]=k.split(',').map(Number);
  return [KM_R*Math.sqrt(3)*(q+r/2), KM_R*1.5*r];
}
let _meti=null, _metiKljuc=null, _metiObljuba=null;
function naloziMete(){
  const k=currentLeague+'/'+_currentSeason;
  if(_metiKljuc===k)return _metiObljuba;
  _metiKljuc=k; _meti=null;
  return _metiObljuba=(async()=>{
    try{
      const r=await fetch(seasonFileUrl(currentLeague+'_meti'),{cache:'no-cache'});
      if(!r.ok)return null;
      const d=await r.json(), vsi=[], poTekmi={}, cone={}, hex={};
      Object.entries(d.tekme||{}).forEach(([mid,ekipi])=>{
        poTekmi[mid]=ekipi.map(([ime,meti])=>{
          const ekipa=normalizeTeamName(ime), v=meti.map(s=>{
            const L=s[1]/1000*28, W=s[2]/1000*15;
            const m={pid:s[0],ekipa,mid:+mid,L,W,z:s[3],per:s[4],t:s[5],cona:_kmCona(L,W,s[5]),hex:_kmHex(W,L)};
            vsi.push(m);
            const c=cone[m.cona]||(cone[m.cona]={a:0,m:0}); c.a++; c.m+=m.z;
            const h=hex[m.hex]||(hex[m.hex]={a:0,m:0}); h.a++; h.m+=m.z;
            return m;
          });
          return [ekipa,v];
        });
      });
      if(vsi.length)_meti={vsi,poTekmi,cone,hex};
    }catch(e){}
    return _meti;
  })();
}
function _kmIgrisce(){
  const l=(x1,y1,x2,y2)=>`<line x1="${x1}" y1="${y1}" x2="${x2}" y2="${y2}"/>`;
  const zac=(KM_KOS.L+Math.sqrt(6.75**2-6.6**2)).toFixed(3);
  return `<g class="km-crta">
    ${l(0,0,15,0)}<rect x="5.05" y="0" width="4.9" height="5.8"/>
    <circle cx="7.5" cy="5.8" r="1.8"/><circle cx="7.5" cy="${KM_KOS.L}" r=".225"/>
    ${l(6.6,1.2,8.4,1.2)}
    <path d="M6.25 ${KM_KOS.L}A1.25 1.25 0 0 0 8.75 ${KM_KOS.L}"/>
    <path d="M.9 0V${zac}A6.75 6.75 0 0 0 14.1 ${zac}V0"/>
  </g>`;
}
function _kmBarva(razlika){
  // hladno (modro) - povprečje lige (sivo) - vroče (rdeče); polna barva pri ±15 točk
  const t=Math.max(-1,Math.min(1,razlika/15)), a=[161,161,170], b=t>0?[239,68,68]:[59,130,246], k=Math.abs(t);
  return `rgb(${a.map((v,i)=>Math.round(v+(b[i]-v)*k)).join(',')})`;
}
function _kmSvg(meti,pogled,liga){
  let vsebina='';
  // cela liga se ne more primerjati sama s sabo: tam primerjamo s povprečjem vseh metov
  const skupaj=_meti.vsi.reduce((s,m)=>s+m.z,0)/_meti.vsi.length*100;
  if(pogled==='cone'){
    const h={};
    meti.forEach(m=>{const x=h[m.hex]||(h[m.hex]={a:0,m:0}); x.a++; x.m+=m.z;});
    const najvec=Math.max(1,...Object.values(h).map(x=>x.a));
    vsebina=Object.entries(h).map(([k,x])=>{
      const [cx,cy]=_kmHexSredina(k);
      if(cy>KM_VISINA||cx<0||cx>15)return '';
      const l=_meti.hex[k], r=KM_R*(.38+.62*Math.sqrt(x.a/najvec));
      // en sam met ne pove nič: barva dobi polno moč šele pri osmih metih
      const barva=_kmBarva((x.m/x.a*100-(liga?skupaj:l.m/l.a*100))*Math.min(1,x.a/8));
      const tocke=[0,1,2,3,4,5].map(i=>{const a=Math.PI/180*(60*i-30); return `${(cx+r*Math.cos(a)).toFixed(2)},${(cy+r*Math.sin(a)).toFixed(2)}`;}).join(' ');
      return `<polygon points="${tocke}" fill="${barva}"/>`;
    }).join('');
  }else{
    // zgrešeni spodaj, zadeti nad njimi
    const order=new Map(meti.map((m,i)=>[m,Math.round(600*i/meti.length)]));
    vsebina=[...meti].sort((a,b)=>a.z-b.z).map(m=>m.L>KM_VISINA?'':m.z
      ?`<circle cx="${m.W.toFixed(2)}" cy="${m.L.toFixed(2)}" r=".17" class="km-z" style="animation-delay:${order.get(m)}ms"/>`
      :`<circle cx="${m.W.toFixed(2)}" cy="${m.L.toFixed(2)}" r=".14" class="km-g" style="animation-delay:${order.get(m)}ms"/>`).join('');
  }
  return `<svg class="km-svg" viewBox="0 0 15 ${KM_VISINA}" role="img" aria-label="Karta metov">${_kmIgrisce()}${vsebina}</svg>`;
}
function _kmCone(meti){
  return KM_CONE.map(([id,ime])=>{
    const v=meti.filter(m=>m.cona===id), a=v.length, z=v.reduce((s,m)=>s+m.z,0), l=_meti.cone[id];
    const lp=l?l.m/l.a*100:0, p=a?z/a*100:0, raz=p-lp;
    return `<div class="km-vr"><span>${ime}</span><span class="km-st">${z}/${a}</span>
      <span class="km-p">${a?Math.round(p)+' %':'—'}</span>
      <span class="km-raz" style="${a>=5?`color:${raz>=0?'var(--green)':'var(--red)'}`:''}">${a?(raz>=0?'+':'−')+Math.abs(Math.round(raz)):''}</span></div>`;
  }).join('');
}
function _kmPovzetek(meti){
  const st=f=>{const v=meti.filter(f), z=v.reduce((s,m)=>s+m.z,0); return `${z}/${v.length}`+(v.length?` (${Math.round(z/v.length*100)} %)`:'');};
  return `Iz igre ${st(()=>true)} · trojke ${st(m=>m.t===3)}`;
}
// Karta v element id; izbira pogleda in četrtine ostane na elementu.
function kartaMetov(id,meti,liga){
  const el=document.getElementById(id);
  if(!el)return;
  if(!meti||!meti.length){el.innerHTML='<div class="empty">Ni zabeleženih metov.</div>';el._km=null;return;}
  // pri več sto metih pike prekrijejo igrišče; izbire obiskovalca ne povozimo
  const rocno=el._km&&el._km.rocno;
  el._km={meti,liga,rocno,pogled:rocno?el._km.pogled:(meti.length>350?'cone':'pike'),cet:0};
  _kmRisi(id);
}
function kmSet(id,kljuc,v){
  const el=document.getElementById(id);
  if(!el||!el._km)return;
  el._km[kljuc]=v;
  if(kljuc==='pogled')el._km.rocno=true;
  _kmRisi(id);
}
function _kmRisi(id){
  const el=document.getElementById(id), {meti,pogled,cet,liga}=el._km;
  const izbrani=cet?meti.filter(m=>cet===5?m.per>4:m.per===cet):meti;
  const gumb=(k,v,t,akt)=>`<button class="${akt?'active':''}" onclick="kmSet('${id}','${k}',${typeof v==='string'?`'${v}'`:v})">${t}</button>`;
  const cetrtine=[[0,'Vse'],[1,'Q1'],[2,'Q2'],[3,'Q3'],[4,'Q4']].concat(meti.some(m=>m.per>4)?[[5,'POD']]:[]);
  el.innerHTML=`<div class="km-krmila">
      <div class="box-cetrt">${gumb('pogled','pike','Meti',pogled==='pike')}${gumb('pogled','cone','Vroče cone',pogled==='cone')}</div>
      <div class="box-cetrt">${cetrtine.map(([v,t])=>gumb('cet',v,t,cet===v)).join('')}</div>
    </div>
    <div class="km">
      <div class="km-levo">${_kmSvg(izbrani,pogled,liga)}
        <div class="km-legenda">${pogled==='cone'
          ?`<span><i style="background:#3b82f6"></i>${liga?'nižji odstotek':'pod povprečjem lige'}</span><span><i style="background:#ef4444"></i>${liga?'višji':'nad njim'}</span><span>večje = več metov</span>`
          :'<span><i class="km-z-l"></i>zadet</span><span><i class="km-g-l"></i>zgrešen</span>'}</div>
      </div>
      <div class="km-desno">
        <div class="km-povz">${_kmPovzetek(izbrani)}</div>
        <div class="km-vr km-gl"><span>Cona</span><span class="km-st">Zad.</span><span class="km-p">%</span><span class="km-raz">liga</span></div>
        ${_kmCone(izbrani)}
      </div>
    </div>`;
}
const _kmNaVoljo=()=>getLg().fiba!==false;
async function _kmNapolni(id,filter){
  if(!document.getElementById(id))return;
  await naloziMete();
  if(_meti)kartaMetov(id,_meti.vsi.filter(filter));
  else{const el=document.getElementById(id); if(el)el.innerHTML='<div class="empty">Lokacije metov za to sezono niso na voljo.</div>';}
}
async function kartaTekme(mid){
  const el=document.getElementById('km-tekma');
  if(!el||el.dataset.mid===String(mid))return;
  el.dataset.mid=mid;
  await naloziMete();
  const ekipi=_meti&&_meti.poTekmi[mid];
  if(!ekipi){el.innerHTML='<div class="empty">Karta metov bo na voljo, ko bo tekma obdelana.</div>';return;}
  el.innerHTML=ekipi.map(([ime],i)=>`<div class="pp-section-title" style="margin-top:${i?22:0}px">${ime}</div><div id="km-tekma-${i}"></div>`).join('');
  ekipi.forEach(([,v],i)=>kartaMetov('km-tekma-'+i,v));
}
// Nerd: izbira ekipe in igralca ter vodilni po conah
async function renderKartaNerd(wrap){
  wrap.innerHTML='<div class="empty">Nalagam mete…</div>';
  await naloziMete();
  if(!_meti){wrap.innerHTML=`<div class="empty">${_kmNaVoljo()?'Lokacije metov za to sezono niso na voljo.':'Za '+(getLg().short||'to ligo')+' lokacij metov ni: tekme se ne beležijo v FIBA LiveStats.'}</div>`;return;}
  const ekipe=[...new Set(_meti.vsi.map(m=>m.ekipa))].sort();
  wrap.innerHTML=`<div class="ctrls km-izbira">
      <select id="km-sel-ekipa" onchange="kmNerdEkipa()"><option value="">Vsa liga</option>${ekipe.map(e=>`<option>${e}</option>`).join('')}</select>
      <select id="km-sel-igr" onchange="kmNerdIzris()"><option value="">Vsi igralci</option></select>
    </div>
    <div id="km-nerd"></div>
    <div class="nerd-section-title" style="margin-top:26px">NAJNATANČNEJŠI PO CONAH</div>
    <div class="km-vodilni">${_kmVodilni()}</div>`;
  kmNerdIzris();
}
function _kmImena(){const m={}; P.forEach(p=>{m[p[F.pid]]=p[F.name];}); return m;}
function kmNerdEkipa(){
  const e=document.getElementById('km-sel-ekipa').value, imena=_kmImena();
  const pidi=[...new Set(_meti.vsi.filter(m=>!e||m.ekipa===e).map(m=>m.pid))].filter(p=>imena[p]).sort((a,b)=>imena[a].localeCompare(imena[b],'sl'));
  document.getElementById('km-sel-igr').innerHTML='<option value="">Vsi igralci</option>'+pidi.map(p=>`<option value="${p}">${imena[p]}</option>`).join('');
  kmNerdIzris();
}
function kmNerdIzris(){
  const e=document.getElementById('km-sel-ekipa').value, p=+document.getElementById('km-sel-igr').value;
  kartaMetov('km-nerd',_meti.vsi.filter(m=>(!e||m.ekipa===e)&&(!p||m.pid===p)),!e&&!p);
}
function _kmVodilni(){
  const imena=_kmImena(), t=Math.max(1,...P.map(p=>p[F.T]));
  return KM_CONE.map(([id,ime])=>{
    // prag raste s sezono, da en sam zadet met ne vodi lestvice
    const prag=(id==='pod'?2:1)*Math.max(4,t);
    const po={};
    _meti.vsi.filter(m=>m.cona===id).forEach(m=>{const x=po[m.pid]||(po[m.pid]={a:0,z:0}); x.a++; x.z+=m.z;});
    const naj=Object.entries(po).filter(([p,x])=>x.a>=prag&&imena[p]).sort((a,b)=>b[1].z/b[1].a-a[1].z/a[1].a||b[1].a-a[1].a).slice(0,3);
    return `<div class="km-vk"><div class="km-vk-n">${ime}<span>vsaj ${prag} metov</span></div>${naj.map(([p,x],i)=>
      `<div class="km-vk-v" onclick="openPlayerByPid(${p})"><span>${i+1}. ${imena[p]}</span><b>${Math.round(x.z/x.a*100)} %</b><em>${x.z}/${x.a}</em></div>`).join('')||'<div class="km-vk-v"><span>Še premalo metov</span></div>'}</div>`;
  }).join('');
}

// ═══ PETERKE IN VPLIV IGRALCA (data/{liga}_peterke.json, scripts/peterke.py) ═══
// Kdo je bil na igrišču, sledimo iz začetne peterke in menjav. Merilo je razlika
// v točkah na 100 posesti (NET), da so primerljive tudi različne minutaže.
// Izračunane minute in plus-minus se ujemajo z zapisnikom pri 98 % nastopov.
let _pet=null, _petKljuc=null, _petObljuba=null;
function naloziPeterke(){
  const k=currentLeague+'/'+_currentSeason;
  if(_petKljuc===k)return _petObljuba;
  _petKljuc=k; _pet=null;
  return _petObljuba=(async()=>{
    try{
      const r=await fetch(seasonFileUrl(currentLeague+'_peterke'),{cache:'no-cache'});
      if(r.ok){
        const d=await r.json(), ekipe={};
        Object.entries(d.ekipe||{}).forEach(([ime,e])=>{ekipe[normalizeTeamName(ime)]=e;});
        if(Object.keys(ekipe).length)_pet={ekipe};
      }
    }catch(e){}
    return _pet;
  })();
}
const _petNet=c=>c.pz>0&&c.pp>0?c.za/c.pz*100-c.proti/c.pp*100:null;
const _petBrez=(t,c)=>({min:t.min-c.min,za:t.za-c.za,proti:t.proti-c.proti,pz:t.pz-c.pz,pp:t.pp-c.pp});
const _petZnak=v=>v==null?'—':(v>0?'+':v<0?'−':'')+Math.abs(v).toFixed(1);
const _petCela=v=>(v>0?'+':v<0?'−':'')+Math.abs(v);
const _petBarva=v=>v==null||v===0?'var(--text)':v>0?'var(--green)':'var(--red)';
function _petVrstaPeterke(p,imena,ekipa){
  const net=_petNet(p), pm=p.za-p.proti;
  return `<div class="pt-v">
    <div class="pt-imena">${ekipa?`<em>${ekipa}</em>`:''}${p.p.map(id=>`<span>${kratkoIme(imena[id]||'?')}</span>`).join('')}</div>
    <div class="pt-st"><b>${Math.round(p.min)}</b><i>min</i></div>
    <div class="pt-st"><b>${_petCela(pm)}</b><i>+/−</i></div>
    <div class="pt-st"><b style="color:${_petBarva(net)}">${_petZnak(net)}</b><i>NET</i></div>
  </div>`;
}
function _petVrstaIgralca(r,ekipa){
  return `<div class="pt-i" onclick="openPlayerByPid(${r.pid})">
    <div class="pt-ime">${r.ime}${ekipa?`<em>${r.ekipa}</em>`:''}<small>${Math.round(r.c.min)} min</small></div>
    <div class="pt-st"><b>${_petZnak(r.z)}</b><i>z njim</i></div>
    <div class="pt-st"><b>${_petZnak(r.b)}</b><i>brez</i></div>
    <div class="pt-st"><b style="color:${_petBarva(r.raz)}">${_petZnak(r.raz)}</b><i>razlika</i></div>
  </div>`;
}
// Igralci z dovolj minutami v obeh stanjih; brez tega "brez njega" ne pove nič.
function _petVpliv(ime,e,imena){
  const prag=Math.max(20,e.skupaj.min*.15);
  return Object.entries(e.igralci).filter(([p,c])=>imena[p]&&c.min>=prag&&e.skupaj.min-c.min>=prag).map(([p,c])=>{
    const z=_petNet(c), b=_petNet(_petBrez(e.skupaj,c));
    return {pid:+p,ime:imena[p],ekipa:ime,c,z,b,raz:z!=null&&b!=null?z-b:null};
  }).filter(r=>r.raz!=null).sort((a,b)=>b.raz-a.raz);
}
async function renderPeterkeNerd(wrap){
  wrap.innerHTML='<div class="empty">Nalagam peterke…</div>';
  await naloziPeterke();
  if(!_pet){wrap.innerHTML=`<div class="empty">${_kmNaVoljo()?'Peterke so na voljo za tekočo sezono.':'Za '+(getLg().short||'to ligo')+' peterk ni: tekme se ne beležijo v FIBA LiveStats.'}</div>`;return;}
  wrap.innerHTML=`<div class="ctrls km-izbira"><select id="pt-sel" onchange="petIzris()"><option value="">Vsa liga</option>${Object.keys(_pet.ekipe).sort().map(e=>`<option>${e}</option>`).join('')}</select></div>
    <div id="pt-vsebina"></div>
    <div class="pt-opomba">NET je razlika v točkah na 100 posesti. Pri manj kot 30 minutah je številka še zelo nezanesljiva.
      »Brez« pomeni, kako je ekipa igrala, ko igralca ni bilo na igrišču; odvisno je tudi od tega, kdo ga je zamenjal.</div>`;
  petIzris();
}
function petIzris(){
  const izbrana=document.getElementById('pt-sel').value, el=document.getElementById('pt-vsebina'), imena=_kmImena();
  if(izbrana){
    const e=_pet.ekipe[izbrana];
    el.innerHTML=`<div class="nerd-section-title">PETERKE PO MINUTAH</div>
      <div class="pt-seznam">${e.peterke.map(p=>_petVrstaPeterke(p,imena)).join('')||'<div class="empty">Še premalo podatkov.</div>'}</div>
      <div class="nerd-section-title" style="margin-top:24px">VPLIV IGRALCEV</div>
      <div class="pt-seznam">${_petVpliv(izbrana,e,imena).map(r=>_petVrstaIgralca(r)).join('')||'<div class="empty">Še premalo minut.</div>'}</div>`;
    return;
  }
  const vse=Object.entries(_pet.ekipe).flatMap(([ime,e])=>e.peterke.map(p=>({...p,ekipa:ime})));
  const prag=Math.max(15,Math.min(40,Math.max(...vse.map(p=>p.min))*.4));
  const naj=vse.filter(p=>p.min>=prag).sort((a,b)=>_petNet(b)-_petNet(a)).slice(0,8);
  const vpliv=Object.entries(_pet.ekipe).flatMap(([ime,e])=>_petVpliv(ime,e,imena)).sort((a,b)=>b.raz-a.raz).slice(0,10);
  el.innerHTML=`<div class="nerd-section-title">NAJBOLJŠE PETERKE LIGE <span class="pt-prag">vsaj ${Math.round(prag)} minut</span></div>
    <div class="pt-seznam">${naj.map(p=>_petVrstaPeterke(p,imena,p.ekipa)).join('')||'<div class="empty">Še premalo podatkov.</div>'}</div>
    <div class="nerd-section-title" style="margin-top:24px">NAJVEČJI VPLIV NA EKIPO</div>
    <div class="pt-seznam">${vpliv.map(r=>_petVrstaIgralca(r,true)).join('')||'<div class="empty">Še premalo minut.</div>'}</div>`;
}
async function _petIgralec(pid,ekipa){
  const el=document.getElementById('pet-igralec');
  if(!el)return;
  await naloziPeterke();
  const e=_pet&&_pet.ekipe[normalizeTeamName(String(ekipa).split(' / ')[0])], c=e&&e.igralci[pid];
  if(!c||c.min<10||e.skupaj.min-c.min<10){el.innerHTML='';return;}
  const z=_petNet(c), b=_petNet(_petBrez(e.skupaj,c));
  el.innerHTML=`<div class="pp-section-title" style="margin-top:14px">VPLIV NA EKIPO</div>
    <div class="pt-profil">
      <div><b style="color:${_petBarva(z)}">${_petZnak(z)}</b><i>z njim (${Math.round(c.min)} min)</i></div>
      <div><b style="color:${_petBarva(b)}">${_petZnak(b)}</b><i>brez njega</i></div>
      <div><b style="color:${_petBarva(z-b)}">${_petZnak(z-b)}</b><i>razlika</i></div>
    </div><div class="pt-opomba" style="margin-top:6px">Razlika v točkah na 100 posesti.</div>`;
}

function renderNerd(){
  const wrap=document.getElementById('nerd-wrap');
  const statusEl=document.getElementById('nerd-status');
  if(!wrap)return;
  if(nerdView==='karta'){renderKartaNerd(wrap);return;}
  if(nerdView==='peterke'){renderPeterkeNerd(wrap);return;}
  if(!pbpLoaded){wrap.innerHTML='<div class="empty">Nalagam PBP...</div>';return;}
  if(!Object.keys(pbpData).length){
    const odigranih=(typeof allMatches!=='undefined'&&allMatches)?allMatches.filter(m=>m.status==='FINISHED').length:0;
    const lg=(typeof getLg==='function')?getLg():null;
    // Ce liga ni na FIBA LiveStats, PBP ne bo nikoli — ne pustimo uporabnika
    // cakati na nekaj, cesar ne bo.
    const brezFibe = lg && lg.fiba===false;
    wrap.innerHTML='<div class="empty">'+(brezFibe
      ? 'Za '+(lg.short||'to ligo')+' play-by-play ne obstaja — tekme se ne beležijo v FIBA LiveStats, zapisniki se vnašajo le v sistem KZS. Statistika tekem je na voljo v zavihkih Igralci in Tekme.'
      : (odigranih
        ? 'Play-by-play za to ligo še ni obdelan. Zajem teče ob ponedeljkih zjutraj.'
        : 'Play-by-play bo na voljo po prvih odigranih tekmah.'))+'</div>';
    return;
  }
  const sel=document.getElementById('nerd-min-sel');
  let minT=parseInt(sel?.value||5);
  if(sel) sel.dataset.zeljeni = sel.dataset.zeljeni || String(minT);
  const nd=computeNerdStats();
  let e=Object.entries(nd.stats).filter(([idx])=>P[idx]&&P[idx][F.T]>=minT);

  // Privzeti prag je 5 tekem, kar je sredi sezone prav, na zacetku pa skrije
  // cisto vse: po treh krogih ni nihce odigral petih tekem. Uporabnik je
  // takrat videl stiri prazne kartice in sklepal, da podatkov ni — ceprav so
  // bili tam. Zato prag znizamo na najvisjega, pri katerem se kdo pojavi, in
  // to povemo.
  // Padec gre do 1, ne do najvisjega stevila tekem: vecina teh kartic so
  // SESTEVKI (clutch tocke, asistence, izgube), ne povprecja. Kdor je zadel
  // zmagoviti kos, ga je zadel — tudi ce je odigral eno samo tekmo. Pri
  // odstotkih sample varuje svoj lastni prag (npr. FG% zahteva vsaj 3 mete).
  let znizano=null;
  if(!e.length){
    const kdorkoli=Object.keys(nd.stats).some(i=>P[i]);
    if(kdorkoli){
      znizano=1;
      minT=1;
      e=Object.entries(nd.stats).filter(([idx])=>P[idx]&&P[idx][F.T]>=minT);
      if(sel) sel.value=String(minT);   // "Min 1 tekma" v izbirniku ze obstaja
    }
  }
  const filtered={stats:Object.fromEntries(e),scoringRuns:nd.scoringRuns};
  const opozorilo = znizano
    ? `<div class="clutch-def" style="border-color:var(--acc);color:var(--sub)">Za prag ${nTekem(parseInt(sel?.dataset.zeljeni||5))} je odigranih premalo tekem, zato so prikazani <b>vsi igralci</b>. Seštevki (točke, asistence) držijo, razlike v odstotkih pa so pri tako majhnem vzorcu večinoma naključje.</div>`
    : '';
  if(statusEl&&!statusEl.textContent.includes('PBP'))
    statusEl.textContent=`${Object.keys(pbpData).length} tekem`;
  if(nerdView==='clutch')wrap.innerHTML=opozorilo+renderClutch(filtered);
  else if(nerdView==='quarters')wrap.innerHTML=opozorilo+renderQuarters(filtered);
  else if(nerdView==='shots')wrap.innerHTML=opozorilo+renderShotTypes(filtered);
  else if(nerdView==='runs')wrap.innerHTML=opozorilo+renderRuns(filtered);
  else if(nerdView==='turnovers')wrap.innerHTML=opozorilo+renderTurnovers(filtered);
  else if(nerdView==='rebounds')wrap.innerHTML=opozorilo+renderRebounds();
  // BFF ne filtriramo po odigranih tekmah: prag velja za igralca, par pa ima
  // svoj naravni prag — stevilo podaj med njima.
  else if(nerdView==='bff')wrap.innerHTML=opozorilo+renderBff();
}

// ═══════════════════════════════════════════════════
// LIVE PBP OVERLAY
// ═══════════════════════════════════════════════════
// reset live state

async function closeMatchOverlay(){
  skrijOverlay('match-overlay');
  document.body.style.overflow='';
  liveMatchId=null;
  if(pbpRefreshTimer){clearInterval(pbpRefreshTimer);pbpRefreshTimer=null;}
}

// ═══════════════════════════════════════════════════
// INIT
// ═══════════════════════════════════════════════════
// ═══════════════════════════════════════════════════
// ELO + PREVIEW
// ═══════════════════════════════════════════════════
_eloRatings=null;
function computeElo(){
  if(_eloRatings)return _eloRatings;
  const K=32,ratings={},history={};
  // Cedevita Olimpija preset samo za 1. SKL
  // Ekipe, ki ne igrajo rednega dela (Cedevita Olimpija zaradi lige ABA), bi v
  // končnico vstopile s privzetimi 1500, kar močno podceni njihovo moč — zato
  // začetna ocena. Uporabimo jo SAMO za ekipe, ki v tej sezoni res nastopajo:
  // sicer se v lestvici pojavi ekipa, ki je v ligi sploh ni (2026/27 je bila
  // Cedevita edina vrstica v tabeli, čeprav v 1. SKL ne igra).
  const PRESET_KNOWN = {'Cedevita Olimpija':1934};
  const _vLigi = new Set(allMatches.flatMap(m=>[m.firstTeamName,m.secondTeamName]));
  const PRESET = currentLeague === 'liga1'
    ? Object.fromEntries(Object.entries(PRESET_KNOWN).filter(([t])=>_vLigi.has(t)))
    : {};
  const finished=allMatches.filter(m=>m.status==='FINISHED'&&
    m.competitions?.[0]?.competitionPhaseName==='Redni del')
    .sort((a,b)=>new Date(a.dateTime)-new Date(b.dateTime));
  finished.forEach(m=>{
    const t1=m.firstTeamName,t2=m.secondTeamName;
    if(!ratings[t1]){ratings[t1]=PRESET[t1]||1500;history[t1]=[];}
    if(!ratings[t2]){ratings[t2]=PRESET[t2]||1500;history[t2]=[];}
    // Pricakovani izid ob POSODOBITVI je namenoma BREZ domacega igrisca (ta je
    // samo v napovedi, eloWinProb + HOME_ELO). Preverjeno 10.10.2026 na 383
    // tekmah: z domacim tudi pri posodobitvi je Brier 0,1995, brez 0,1991 —
    // teoreticno "pravilnejsa" razlicica ne izboljsa napovedi, zato ostane.
    const e1=1/(1+10**((ratings[t2]-ratings[t1])/400));
    const s1=m.firstTeamScore>m.secondTeamScore?1:0;
    ratings[t1]=Math.round(ratings[t1]+K*(s1-e1));
    ratings[t2]=Math.round(ratings[t2]+K*((1-s1)-(1-e1)));
    history[t1].push({round:m.round||0,elo:ratings[t1]});
    history[t2].push({round:m.round||0,elo:ratings[t2]});
  });
  Object.entries(PRESET).forEach(([t,r])=>{if(!ratings[t])ratings[t]=r;});
  _eloRatings={ratings,history};
  return _eloRatings;
}

// ═══════════════════════════════════════════════════
// bElo — Blažev ELO: moč posameznega igralca
// Meri prispevek igralca k uspehu, neodvisno od ekipe.
// Zvezda v šibki ekipi je nagrajena; balast v močni ne.
// Gradi se čez sezono — vsaka tekma posodobi oceno.
// ═══════════════════════════════════════════════════
_bEloRatings=null;
function computeBElo(){
  if(_bEloRatings)return _bEloRatings;
  const START=1500;
  const elo=computeElo().ratings; // ekipni ELO za jakost nasprotnika
  const ratings={}, history={}, meta={};

  // Kronološko VSE odigrane tekme (redni del + končnica).
  // Končnica šteje z višjim K — playoff tekme so težje in bolj premaknejo moč.
  const isPlayoff=m=>{
    const ph=(m.competitions?.[0]?.competitionPhaseName||'').toLowerCase();
    return ph.includes('končni')||ph.includes('finale')||ph.includes('polfinale')||ph.includes('četrtfinale')||ph.includes('za obstanek')||ph.includes('play');
  };
  const finished=allMatches.filter(m=>m.status==='FINISHED')
    .sort((a,b)=>new Date(a.dateTime)-new Date(b.dateTime));

  finished.forEach(m=>{
    const t1=m.firstTeamName,t2=m.secondTeamName;
    const win1=m.firstTeamScore>m.secondTeamScore;
    const oppElo={[t1]:elo[t2]||1500,[t2]:elo[t1]||1500};
    const teamWon={[t1]:win1,[t2]:!win1};
    const K=isPlayoff(m)?32:24; // končnica teža 32, redni del 24

    // Zberi statistike obeh ekip v tej tekmi
    const ms=matchStatsCache[m.id];
    if(!ms)return;
    [ms.firstTeam,ms.secondTeam].forEach(side=>{
      if(!side?.playerStats)return;
      const team=normalizeTeamName(side.teamName);
      const won=teamWon[team];
      // Ali ima ta tekma EFE podatke? (3. SKL jih nima → uporabi TOČKE kot merilo)
      const hasEfe=side.playerStats.some(p=>p.played&&(p.efficiencyCustom||p.efficiency||0)!==0);
      // qualVal = merilo individualne kakovosti igralca v tej tekmi
      const qualVal=ps=>hasEfe?(ps.efficiencyCustom||ps.efficiency||0):(ps.points||ps.toc||0);
      // Referenca (liga povprečje merila) in teža — različni za EFE vs točke
      const qRef=hasEfe?10:8;          // ~povprečen EFE ≈10, ~povprečne točke ≈8
      const qWeight=hasEfe?0.8:0.9;    // točke imajo nekoliko večjo težo (edino merilo)
      // Vsota merila v ekipi (za delež prispevka)
      const effs=side.playerStats.filter(p=>p.played).map(p=>qualVal(p));
      const totEff=effs.reduce((s,e)=>s+Math.max(e,0),0)||1;

      side.playerStats.forEach(ps=>{
        if(!ps.played)return;
        const pid=ps.playerId;
        const efe=qualVal(ps);   // EFE ali točke, odvisno od lige
        if(!ratings[pid]){ratings[pid]=START;history[pid]=[];meta[pid]={name:(ps.matchTeamPlayerFirstname||'').trim()+' '+(ps.matchTeamPlayerLastname||'').trim(),team,games:0};}
        meta[pid].team=team; meta[pid].games++;

        // Pričakovan izid glede na ekipni ELO igralca vs nasprotnik
        const myTeamElo=elo[team]||1500;
        const expected=1/(1+10**((oppElo[team]-myTeamElo)/400));
        const actual=won?1:0;

        // ─── Relativni prispevek igralca v EKIPI (jedro proti ekipnemu biasu) ───
        // share = delež ekipne efektivnosti, ki ga prispeva ta igralec.
        // pricakDelez = 1/n (kolikor bi prispeval povprečen igralec rotacije).
        // relShare = share / pricakDelez:  1 = povprečen, >1 nosilec, <1 potnik.
        const nPlayed=side.playerStats.filter(p=>p.played).length||1;
        const share=Math.max(0,efe)/totEff;
        const pricakDelez=1/nPlayed;
        let relShare=share/pricakDelez; // 0 (ni prispeval) .. ~nPlayed (nosi vse)

        // Ekipni izid uteži z relativnim prispevkom:
        //  - ob ZMAGI nagrado dobi predvsem nosilec (relShare>1), potnik malo (0.3 floor)
        //  - ob PORAZU je nosilec bolj kaznovan, potnik manj (ni bil glavni krivec)
        const teamResult=actual-expected; // + ob zmagi (zlasti če nepričakovana), - ob porazu
        let resultMult;
        if(teamResult>=0){ // zmaga (ali boljši izid od pričakovanega)
          resultMult=Math.min(2.2,Math.max(0.3,relShare)); // potnik ne potuje gor z ekipo
        }else{ // poraz
          resultMult=Math.min(2.2,Math.max(0.5,relShare)); // nosilec bolj kaznovan
        }
        // Individualna kakovost: merilo vs liga povprečje. JEDRO neodvisnosti od ekipe.
        // EFE-lige: EFE vs ~10. Točkovne lige (3.SKL): točke vs ~8.
        let qualityAdj=Math.max(-12,Math.min(12,(efe-qRef)*qWeight));
        if(!won&&qualityAdj>0)qualityAdj*=0.6;

        const delta=K*teamResult*resultMult + qualityAdj;
        ratings[pid]=Math.round(ratings[pid]+delta);
        history[pid].push({round:m.round||0,belo:ratings[pid]});
      });
    });
  });

  _bEloRatings={ratings,history,meta};
  return _bEloRatings;
}

// Napoved moči ekipe = povprečje bElo njenih igralcev (utežено z nastopi)
function predictTeamStrength(teamName){
  const {ratings,meta}=computeBElo();
  const players=Object.entries(meta).filter(([pid,m])=>normalizeTeamName(m.team)===normalizeTeamName(teamName));
  if(!players.length)return null;
  // Utež po številu tekem (redni igralci štejejo bolj)
  let wSum=0,wTot=0;
  players.forEach(([pid,m])=>{
    const w=Math.min(m.games,15);
    wSum+=ratings[pid]*w; wTot+=w;
  });
  return wTot?Math.round(wSum/wTot):null;
}

// ═══════════════════════════════════════════════════
// POWER RANKING — moč ekip iz OVR postave + forma
// OVR uporablja ligaška sidra → pripravljeno za cross-liga
// ═══════════════════════════════════════════════════
function computeTeamPower(){
  const {ratings:be,meta}=computeBElo();
  const elo=computeElo().ratings;
  // Zberi igralce po ekipi z OVR + doprinosom (tekme)
  const teams={};
  // Iz P (igralci) — uporabimo OVR (z ligaškim sidrom) + igralčev volumen
  const seen={};
  P.forEach(p=>{
    const pid=p[F.pid];
    if(seen[pid])return; seen[pid]=1;
    // združi po pid (več vrstic = več ekip; vzemi glavno)
    let merged=[...p],teams_set=new Set([p[F.team]]);
    P.forEach(x=>{if(x!==p&&x[F.pid]===pid){teams_set.add(x[F.team]);[F.T,F.MIN,F.toc,F.nap,F.obr,F.pod,F.sto,F.blk,F.efe,F.pip,F.fg2m,F.fg2a,F.fg3m,F.fg3a,F.ftm,F.fta,F.izg].forEach(fi=>merged[fi]+=x[fi]);}});
    const team=normalizeTeamName([...teams_set][0]);
    const ovr=bEloToOvr(be[pid]);
    if(ovr==null||merged[F.T]<2)return;
    (teams[team]=teams[team]||[]).push({pid,name:merged[F.name],ovr,games:merged[F.T],min:merged[F.MIN]});
  });
  // Moč ekipe = utežen OVR (top postava šteje bolj, utež po minutah)
  const result=[];
  Object.entries(teams).forEach(([team,players])=>{
    if(_isExcludedTeam(team))return; // Olimpija ven (igra le končnico)
    players.sort((a,b)=>b.ovr-a.ovr);
    // utež: minute (nosilci) + bonus za globino postave
    let wSum=0,wTot=0;
    players.forEach((pl,i)=>{
      const w=Math.min(pl.min,800)*(i<8?1:0.4); // rotacija top 8 šteje polno
      wSum+=pl.ovr*w; wTot+=w;
    });
    const coreOvr=wTot?wSum/wTot:0;
    // forma: zadnjih 5 tekem ekipe
    const teamMatches=allMatches.filter(m=>m.status==='FINISHED'&&(normalizeTeamName(m.firstTeamName)===team||normalizeTeamName(m.secondTeamName)===team))
      .sort((a,b)=>new Date(b.dateTime)-new Date(a.dateTime));
    const last5=teamMatches.slice(0,5).map(m=>{
      const home=normalizeTeamName(m.firstTeamName)===team;
      const won=home?m.firstTeamScore>m.secondTeamScore:m.secondTeamScore>m.firstTeamScore;
      return won?'W':'L';
    });
    const wins=teamMatches.filter(m=>{const home=normalizeTeamName(m.firstTeamName)===team;return home?m.firstTeamScore>m.secondTeamScore:m.secondTeamScore>m.firstTeamScore;}).length;
    result.push({
      team, players:players.slice(0,3), nPlayers:players.length,
      kaderPower:Math.round(coreOvr*10)/10,   // surova moč postave
      power:Math.round(coreOvr*10)/10,         // bo prepisano z mešanico
      elo:Math.round(elo[team]||1500),
      last5, record:`${wins}-${teamMatches.length-wins}`,
      games:teamMatches.length
    });
  });

  // ── Mešanica: 65% moč postave + 35% dejanski rezultati (ELO) ──
  // Power ranking ne meri le teoretičnega kadra, ampak tudi kdo dejansko zmaguje.
  if(result.length){
    const pows=result.map(r=>r.kaderPower), elos=result.map(r=>r.elo);
    const pMin=Math.min(...pows),pMax=Math.max(...pows);
    const eMin=Math.min(...elos),eMax=Math.max(...elos);
    // ELO preslikam na isto skalo kot kadrovska moč
    const eloToScale=e=>pMin+(e-eMin)/(eMax-eMin||1)*(pMax-pMin);
    result.forEach(r=>{
      r.power=Math.round((0.65*r.kaderPower+0.35*eloToScale(r.elo))*10)/10;
    });
  }
  // Rangiraj po skupni moči (kader + rezultati)
  result.sort((a,b)=>b.power-a.power);
  return result;
}

// ═══════════════════════════════════════════════════
// PREGLED — dashboard: utrip lige v enem pogledu
// ═══════════════════════════════════════════════════
// Pregled pred začetkom sezone: koledar že obstaja, odigranih tekem pa ni.
// Namesto praznih šablon (ki se ne bi nikoli napolnile) pokažemo odštevanje
// do prve tekme in prve kroge — edino, kar je takrat sploh na voljo.
function preseasonHtml(){
  const lgColor = currentLeague==='liga1'?'#f97316':currentLeague==='liga2'?'#3b82f6':'#a855f7';
  const now = new Date();
  // Tekma, ki TEČE, ima prednost pred odštevanjem — sicer bi med prvo tekmo
  // sezone pisalo "sezona se še ni začela" in odštevalo do naslednje.
  const zivaM = allMatches.find(m=>m.status==='LIVE'
                || (typeof liveScores!=='undefined' && liveScores[m.id]?.isLive));
  const prih = allMatches
    .filter(m=>m.dateTime && new Date(m.dateTime) > now)
    .sort((a,b)=>new Date(a.dateTime)-new Date(b.dateTime));
  const prva = zivaM || prih[0] || allMatches.slice().sort((a,b)=>new Date(a.dateTime)-new Date(b.dateTime))[0];

  // KZS ob objavi koledarja ure pogosto še nima nastavljene (dateTime = 00:00Z).
  // V tem primeru izpišemo samo datum — sicer bi lokalni čas pokazal izmišljeno
  // uro (npr. "02:00") za tekmo, ki se seveda ne igra ponoči.
  // Na ozkem zaslonu kratka imena (isti vzorec kot drugje v aplikaciji) —
  // sicer se "Perspektiva Ilirija" odreže na "Perspek...".
  const ozko = window.matchMedia('(max-width:640px)').matches;
  const ime = n => ozko ? (TEAM_SHORT[normalizeTeamName(n)] || n) : n;
  const datum = m => datumTekme(m.dateTime);   // skupna varovalka, glej uraTekme()

  let odst = '';
  if(prva){
    const ms = new Date(prva.dateTime) - now;
    if(ms > 0){
      const d = Math.floor(ms/86400000), h = Math.floor(ms%86400000/3600000);
      odst = d>0 ? `${d}d ${h}h` : `${h}h`;
    }
  }

  // V živo: rezultat in četrtina. Sicer: odštevanje do začetka.
  let sredina = odst || '—';
  if(zivaM){
    const ls=(typeof liveScores!=='undefined')?liveScores[zivaM.id]:null;
    const s1=ls?.score1 ?? zivaM.firstTeamScore ?? 0, s2=ls?.score2 ?? zivaM.secondTeamScore ?? 0;
    sredina = `${s1} : ${s2}`;
  }

  const kartica = prva ? `
    <div style="background:var(--card);border:1px solid var(--border);border-radius:20px;padding:22px;margin-bottom:16px;text-align:center;cursor:pointer"
         onclick="openMatch(${prva.id})">
      <div style="font-family:var(--fm);font-size:.6875rem;letter-spacing:.08em;text-transform:uppercase;color:${zivaM?'var(--red)':'var(--mut)'};margin-bottom:14px">${zivaM?'● Tekma v teku':'Prva tekma sezone'}</div>
      <div class="ps-match">
        <div style="display:flex;flex-direction:column;align-items:center;gap:8px;min-width:0">
          ${teamLogoHtml(prva.firstTeamName,46)}
          <div style="font-weight:700">${prva.firstTeamName}</div>
        </div>
        <div style="min-width:0">
          <div style="font-family:var(--fm);font-size:1.6rem;font-weight:800;color:${zivaM?'var(--red)':lgColor};white-space:nowrap">${sredina}</div>
          <div style="font-size:.7rem;color:var(--mut)">${zivaM?'v živo':'do začetka'}</div>
        </div>
        <div style="display:flex;flex-direction:column;align-items:center;gap:8px;min-width:0">
          ${teamLogoHtml(prva.secondTeamName,46)}
          <div style="font-weight:700">${prva.secondTeamName}</div>
        </div>
      </div>
      <div style="margin-top:14px;font-size:.8rem;color:var(--sub)">${datum(prva)}${prva.sportHallName?' · '+prva.sportHallName:''}</div>
    </div>` : '';

  const seznam = prih.slice(0,6).map(m=>`
    <div style="display:flex;align-items:center;gap:10px;padding:9px 12px;border-bottom:1px solid var(--border)">
      <div style="flex:1;display:flex;align-items:center;gap:8px;min-width:0">
        ${teamLogoHtml(m.firstTeamName,20)}<span class="ps-tn">${ime(m.firstTeamName)}</span>
      </div>
      <div style="font-family:var(--fm);font-size:.7rem;color:var(--mut);white-space:nowrap">${datum(m)}</div>
      <div style="flex:1;display:flex;align-items:center;gap:8px;justify-content:flex-end;min-width:0">
        <span class="ps-tn">${ime(m.secondTeamName)}</span>${teamLogoHtml(m.secondTeamName,20)}
      </div>
    </div>`).join('');

  const ekip = new Set(allMatches.flatMap(m=>[m.firstTeamName,m.secondTeamName])).size;

  return `
    <div style="margin-bottom:18px">
      <h2 style="margin:0">Pregled <span style="color:${lgColor}">${getLg().short||''}</span></h2>
      <div style="font-size:.82rem;color:var(--sub);font-family:var(--fm);margin-top:4px">
        ${zivaM ? `${seasonLabel()} — prva tekma je v teku.` : `${seasonLabel()} — sezona se še ni začela.`}
      </div>
    </div>
    ${kartica}
    <div style="background:var(--card);border:1px solid var(--border);border-radius:16px;overflow:hidden;margin-bottom:14px">
      <div style="padding:11px 12px;font-family:var(--fm);font-size:.6875rem;letter-spacing:.06em;text-transform:uppercase;color:var(--mut);border-bottom:1px solid var(--border)">Prve tekme</div>
      ${seznam || '<div style="padding:14px;color:var(--mut)">Koledar še ni objavljen.</div>'}
    </div>
    <div style="display:flex;gap:10px;flex-wrap:wrap;align-items:center">
      <button class="nb" onclick="showTab('tekme')"
        style="background:${lgColor};color:#fff;border:none;border-radius:12px;padding:10px 16px;font-weight:700;cursor:pointer">
        Ves razpored →</button>
      <div style="font-size:.78rem;color:var(--mut)">
        ${ekip} ekip · ${allMatches.length} tekem. Statistika, lestvice in ocene se začnejo polniti po prvem krogu.
      </div>
    </div>`;
}

function renderPregled(){
  const wrap=document.getElementById('pregled-wrap');
  if(!wrap)return;
  if(!P.length){
    // Razlikuj DVE stanji, ki sta si na videz enaki:
    //  a) podatki se še nalagajo → šablone in ponovni poskus,
    //  b) sezona se še ni začela (koledar je tu, odigranih tekem ni) →
    //     šablone se ne bi nikoli napolnile in stran bi izgledala pokvarjena.
    const koledarTu = allMatches.length > 0;
    const odigrane  = koledarTu && allMatches.some(m=>m.status==='FINISHED');
    if(koledarTu && !odigrane){ wrap.innerHTML = preseasonHtml(); return; }

    wrap.innerHTML=`<div style="margin-bottom:22px">
        <div class="skeleton" style="width:200px;height:30px;border-radius:8px"></div>
        <div class="skeleton" style="width:140px;height:14px;border-radius:6px;margin-top:8px"></div>
      </div>
      <div class="skeleton" style="width:100%;height:172px;border-radius:20px;margin-bottom:14px"></div>
      <div class="pregled-grid">
        <div class="skeleton" style="height:150px;border-radius:16px"></div>
        <div class="skeleton" style="height:150px;border-radius:16px"></div>
      </div>`;
    // P še ni pripravljen — poskusi znova (do ~12s, za velike JSON-e na počasni povezavi)
    if((window._pregledRetry=(window._pregledRetry||0)+1)<=60){
      setTimeout(()=>{if(document.getElementById('tab-pregled')?.classList.contains('active'))renderPregled();},200);
    }
    return;
  }
  window._pregledRetry=0;

  const lgColor=currentLeague==='liga1'?'#f97316':currentLeague==='liga2'?'#3b82f6':'#a855f7';

  // — Vodilni MVP — (getLeaguePlayers = združeni totali tudi pri prestopih)
  const _lp=getLeaguePlayers();
  const mvp=SKL.race().ranked[0];

  // — Power top 3 — (rabi matchStatsCache; med hitrim pregledom še ni)
  const _hasFull=Object.keys(matchStatsCache).length>0;
  let power=[]; if(_hasFull){try{power=computeTeamPower().slice(0,3);}catch(e){}}

  // — bElo top 3 — (rabi matchStatsCache)
  let beTop=[], ratings={}, meta={};
  if(_hasFull){
    const r=computeBElo(); ratings=r.ratings; meta=r.meta;
    beTop=Object.entries(ratings).map(([pid,be])=>({pid:parseInt(pid),be,...meta[pid]}))
      .filter(x=>x.games>=3).sort((a,b)=>b.be-a.be).slice(0,3);
  }

  // — Naslednja tekma —
  const now=new Date();
  const next=allMatches.filter(m=>m.status!=='FINISHED'&&m.status!=='LIVE'&&m.firstTeamName&&m.secondTeamName&&new Date(m.dateTime)>now)
    .sort((a,b)=>new Date(a.dateTime)-new Date(b.dateTime))[0];

  let html=SKL.dashboard(mvp,next);
  html+='<div class="pregled-grid">';

  // ── Kartica: Power top 3 ──
  if(power.length){
    let rows=power.map((t,i)=>`<div style="display:flex;align-items:center;gap:10px;padding:6px 0${i<power.length-1?';border-bottom:1px solid var(--border)':''}">
      <span class="rang${i===0?' prvi':''}">${i+1}</span>
      ${teamLogoHtml(t.team,26)}
      <span style="flex:1;font-family:var(--fh);font-weight:600;font-size:.86rem;min-width:0">${t.team}</span>
      <span class="vr">${t.power}</span>
    </div>`).join('');
    html+=`<div class="pregled-card" onclick="showTab('power')" style="--pc:#10b981">
      <div class="pregled-card-h">Najmočnejše ekipe</div>${rows}
    </div>`;
  } else if(!_hasFull){
    html+=`<div class="pregled-card" style="--pc:#10b981">
      <div class="pregled-card-h">Najmočnejše ekipe</div>
      ${[0,1,2].map(()=>'<div class="skeleton" style="height:20px;border-radius:6px;margin:8px 0"></div>').join('')}
    </div>`;
  }

  // ── Kartica: bElo top 3 ──
  if(beTop.length){
    let rows=beTop.map((x,i)=>{
      const pIdx=P.findIndex(z=>z[F.pid]===x.pid);
      return `<div style="display:flex;align-items:center;gap:10px;padding:6px 0${i<beTop.length-1?';border-bottom:1px solid var(--border)':''}" onclick="event.stopPropagation();showPlayer(${pIdx})">
        <span class="rang${i===0?' prvi':''}">${i+1}</span>
        ${teamLogoHtml(x.team,26)}
        <span style="flex:1;font-family:var(--fh);font-weight:600;font-size:.86rem;min-width:0">${x.name}</span>
        <span class="vr">${x.be}</span>
      </div>`;
    }).join('');
    html+=`<div class="pregled-card" onclick="showTab('belo')" style="--pc:#fbbf24">
      <div class="pregled-card-h">Najmočnejši igralci <span>bElo</span></div>${rows}
    </div>`;
  } else if(!_hasFull){
    html+=`<div class="pregled-card" style="--pc:#fbbf24">
      <div class="pregled-card-h">Najmočnejši igralci <span>bElo</span></div>
      ${[0,1,2].map(()=>'<div class="skeleton" style="height:20px;border-radius:6px;margin:8px 0"></div>').join('')}
    </div>`;
  }

  html+='</div>';  // konec pregled-grid

  // ── Statistični poudarki: top trojkar / skokar / asistent (na tekmo) ──
  const minT=Math.max(1,Math.round(allMatches.filter(m=>m.status==='FINISHED').length*0.3/5));
  const elig=_lp.filter(p=>p[F.T]>=minT);
  function topBy(fn){return elig.map(p=>({p,v:fn(p)})).sort((a,b)=>b.v-a.v)[0];}
  const leaders=[
    {ic:'🎯',ik:'tarca',lab:'Trojke / tekmo',get:topBy(p=>p[F.fg3m]/Math.max(p[F.T],1)),fmt:v=>v.toFixed(1),col:'#a855f7'},
    {ic:'💪',ik:'skok',lab:'Skoki / tekmo',get:topBy(p=>(p[F.nap]+p[F.obr])/Math.max(p[F.T],1)),fmt:v=>v.toFixed(1),col:'#10b981'},
    {ic:'🎩',ik:'podaja',lab:'Asist. / tekmo',get:topBy(p=>p[F.pod]/Math.max(p[F.T],1)),fmt:v=>v.toFixed(1),col:'#3b82f6'},
    {ic:'🔥',ik:'zoga',lab:'Točke / tekmo',get:topBy(p=>p[F.toc]/Math.max(p[F.T],1)),fmt:v=>v.toFixed(1),col:lgColor},
  ].filter(x=>x.get&&(leagueHasFullStats()||['tarca','zoga'].includes(x.ik)));
  if(leaders.length){
    html+=`<div class="pregled-sec-h">Statistični poudarki</div>`;
    html+='<div class="pregled-stat-grid">';
    leaders.forEach(L=>{
      const p=L.get.p, pIdx=P.findIndex(z=>z[F.pid]===p[F.pid]);
      const ini=(p[F.name]||'').split(' ').map(w=>w[0]).join('').slice(0,2);
      const ph=playerPhotoUrl(p[F.pid]);
      const tc=TEAM_COLORS[p[F.team]]||L.col;
      const av=ph?`<img src="${ph}" class="pstat-img" onerror="_ppPhotoErr(this,'${ini}',38)">`:`<div class="pstat-fb" style="background:${tc}33;color:${tc}">${ini}</div>`;
      html+=`<div class="pregled-stat" onclick="showPlayer(${pIdx})" style="--pc:${L.col}">
        <div class="pstat-top"><span class="pstat-ic"><svg class="ic" style="width:15px;height:15px"><use href="#i-${L.ik}"/></svg></span><span class="pstat-lab">${L.lab}</span><span style="margin-left:auto;font-size:.6875rem;color:var(--mut);font-family:var(--fm);white-space:nowrap">${izTekem(p[F.T])}</span></div>
        <div class="pstat-val" data-count="${L.fmt(L.get.v)}" data-dec="1">0</div>
        <div class="pstat-pl">${av}<span class="pstat-name"><span class="nm-full">${p[F.name]}</span><span class="nm-short">${kratkoIme(p[F.name])}</span></span></div>
      </div>`;
    });
    html+='</div>';
  }

  wrap.innerHTML=html;
  Court.refresh();
  // Pregled stevcev doslej ni sprozil, zato so se najbolj vidne stevilke na
  // strani — kartica MVP in statisticni poudarki — izrisale takoj in mirno.
  requestAnimationFrame(()=>{
    activateCounters(wrap);
    staggerReveal(wrap,'.pregled-card, .pregled-stat, .pregled-res');
  });
}
function drawTeamEloChart(topTeams){
  const e=computeElo();
  const series=topTeams.map(t=>({team:t.team,color:TEAM_COLORS[t.team]||'#10b981',hist:(e.history[t.team]||[])})).filter(s=>s.hist.length>=2);
  if(series.length<2)return '';
  const W=720,H=260,padL=44,padR=16,padT=16,padB=42;
  const cw=W-padL-padR,ch=H-padT-padB;
  const maxN=Math.max(...series.map(s=>s.hist.length));
  const allVals=series.flatMap(s=>s.hist.map(h=>h.elo));
  const lo=Math.min(1500,...allVals)-15, hi=Math.max(1500,...allVals)+15;
  const xAt=i=>padL+(maxN===1?cw/2:i/(maxN-1)*cw);
  const yAt=v=>padT+ch-((v-lo)/(hi-lo||1))*ch;
  let svg=`<svg viewBox="0 0 ${W} ${H}" style="width:100%;display:block;overflow:visible">`;
  // gridlines
  [0,0.25,0.5,0.75,1].forEach(f=>{
    const y=padT+ch-f*ch, v=Math.round(lo+(hi-lo)*f);
    svg+=`<line x1="${padL}" y1="${y}" x2="${W-padR}" y2="${y}" stroke="rgba(255,255,255,.05)"/>`;
    svg+=`<text x="${padL-6}" y="${y+3}" font-size="9" fill="var(--mut)" text-anchor="end" font-family="Inter,sans-serif">${v}</text>`;
  });
  // sidro 1500
  if(1500>=lo&&1500<=hi){const y=yAt(1500);svg+=`<line x1="${padL}" y1="${y}" x2="${W-padR}" y2="${y}" stroke="var(--mut)" stroke-dasharray="5,4" opacity=".4"/>`;}
  // linije
  series.forEach(s=>{
    const pts=s.hist.map((h,i)=>`${xAt(i)},${yAt(h.elo)}`).join(' ');
    svg+=`<polyline points="${pts}" fill="none" stroke="${s.color}" stroke-width="2.5" stroke-linejoin="round" stroke-linecap="round" opacity=".9"/>`;
    // končna pika
    const last=s.hist[s.hist.length-1];
    svg+=`<circle cx="${xAt(s.hist.length-1)}" cy="${yAt(last.elo)}" r="3.5" fill="${s.color}"/>`;
  });
  // x os oznake (krogi)
  [0,Math.floor((maxN-1)/2),maxN-1].forEach(i=>{
    svg+=`<text x="${xAt(i)}" y="${H-padB+18}" font-size="9" fill="var(--mut)" text-anchor="middle" font-family="Inter,sans-serif">K${i+1}</text>`;
  });
  svg+='</svg>';
  // legenda
  const leg=series.map(s=>`<span style="display:inline-flex;align-items:center;gap:5px;font-size:.7rem;font-family:var(--fm);color:var(--sub)"><span style="width:10px;height:10px;border-radius:3px;background:${s.color}"></span>${TEAM_SHORT[s.team]||s.team}</span>`).join('');
  return `<div style="background:var(--card);border:1px solid var(--border);border-radius:14px;padding:16px 18px;margin-bottom:18px">
    <div style="font-family:var(--fm);font-size:.6875rem;letter-spacing:.06em;color:var(--mut);text-transform:uppercase;margin-bottom:12px;font-weight:700">Moč (ELO) skozi sezono — top ekipe</div>
    ${svg}
    <div style="display:flex;gap:14px;flex-wrap:wrap;margin-top:12px;justify-content:center">${leg}</div>
  </div>`;
}

// ═══════════════════════════════════════════════════
// 3x3 DRŽAVC — lasten pogled (NE kalup 5-na-5)
// ═══════════════════════════════════════════════════
let _t3Loaded=false;
async function show3x3(){
  // skrij vse 5-na-5 tabe, pokaži 3x3
  document.querySelectorAll('.tab').forEach(e=>e.classList.remove('active'));
  const t=document.getElementById('tab-3x3');
  if(t)t.classList.add('active');
  // skrij 5-na-5 navigacijo (tabi niso relevantni za 3x3)
  const nav=document.querySelector('nav.nav');
  if(nav)nav.style.display='none';
  render3x3();  // takoj pokaži (vgrajeni podatki kot rezerva)
  // poskusi naložiti žive podatke (posodobljene prek GitHub Action)
  if(!_t3Loaded){
    _t3Loaded=true;
    try{
      const r=await fetch(seasonFileUrl('drzavc_3x3'),{cache:'no-cache'});
      if(r.ok){
        const live=await r.json();
        if(live&&live.tournaments&&live.tournaments.length){
          DRZAVC_3X3.season=live.season||DRZAVC_3X3.season;
          DRZAVC_3X3.tournaments=live.tournaments;
          if(live.seriesStandings) DRZAVC_3X3.seriesStandings=live.seriesStandings;
          render3x3();  // ponovno z živimi podatki
        }
      }
    }catch(e){/* offline ali datoteka še ne obstaja — obdrži vgrajene */}
  }
}

// moč ekipe = vsota FIBA ranking točk članov
function _t3TeamPower(team){return team.players.reduce((s,p)=>s+(p.rank||0),0);}
function _t3Fmt(n){return n>=1000?(n/1000).toFixed(n>=10000?0:1)+'k':String(n);}

let _t3TourIdx=0;
let _t3Mode='tours';
function set3x3Mode(m){_t3Mode=m;render3x3();}
function select3x3Tour(i){_t3TourIdx=i;render3x3();}

function render3x3(){
  const wrap=document.getElementById('t3x3-wrap');
  if(!wrap)return;
  const tours=DRZAVC_3X3.tournaments;
  const series=DRZAVC_3X3.seriesStandings;

  let html=`<div style="margin-bottom:18px">
    <div style="display:flex;align-items:center;gap:10px;flex-wrap:wrap">
      <div style="font-family:var(--fh);font-weight:800;font-size:1.8rem;letter-spacing:-.01em">3x3 Državc</div>
      <span style="background:linear-gradient(135deg,#510861,#7c1fa0);color:#fff;font-family:var(--fm);font-size:.6875rem;font-weight:700;padding:4px 10px;border-radius:20px;letter-spacing:.05em">DRŽAVNO PRVENSTVO · ČLANI</span>
    </div>
    <div style="font-size:.82rem;color:var(--mut);font-family:var(--fm);margin-top:4px">Serija turnirjev · sezona ${DRZAVC_3X3.season}</div>
  </div>`;

  // preklopnik Turnirji / Skupno (samo če obstaja skupna lestvica)
  if(series&&series.standings&&series.standings.length){
    html+=`<div class="t3-modebar">
      <button class="t3-modebtn ${_t3Mode==='tours'?'active':''}" onclick="set3x3Mode('tours')">Turnirji</button>
      <button class="t3-modebtn ${_t3Mode==='series'?'active':''}" onclick="set3x3Mode('series')">Skupna lestvica${series.progress?` · ${series.progress}`:''}</button>
    </div>`;
  }

  if(_t3Mode==='series' && series && series.standings){
    // ── SKUPNA LESTVICA SERIJE ──
    html+=`<div style="font-family:var(--fm);font-size:.7rem;letter-spacing:.06em;color:var(--mut);text-transform:uppercase;font-weight:700;margin:6px 0 4px">Skupna razvrstitev${series.progress?` · ${series.progress} turnirjev`:''}</div>`;
    if(series.updated) html+=`<div style="font-size:.74rem;color:var(--mut);margin-bottom:12px">${series.updated}</div>`;
    html+='<div class="t3-series">';
    const maxPts=series.standings[0]?.pts||1;
    series.standings.forEach(s=>{
      const medal=s.rank===1?'🥇':s.rank===2?'🥈':s.rank===3?'🥉':'';
      const barW=Math.round((s.pts/maxPts)*100);
      html+=`<div class="t3-srow">
        <div class="t3-srank">${medal||s.rank}</div>
        <div class="t3-sbody">
          <div class="t3-sname">${s.team}</div>
          <div class="t3-sbar"><div class="t3-sbar-fill" style="width:${barW}%"></div></div>
        </div>
        <div class="t3-spts">${s.pts}</div>
      </div>`;
    });
    html+='</div>';
    wrap.innerHTML=html;
    return;
  }

  // ── POGLED PO TURNIRJIH ──
  const tour=tours[_t3TourIdx]||tours[0];
  const completed=tour.status==='completed';
  const isLive=tour.status==='live';
  const hasGames=(tour.games||[]).length>0;
  const teams=[...tour.teams].sort((a,b)=>_t3TeamPower(b)-_t3TeamPower(a));
  const maxPow=_t3TeamPower(teams[0])||1;

  // izbirnik turnirjev
  html+='<div class="t3-tourbar">';
  tours.forEach((t,i)=>{
    const act=i===_t3TourIdx?'active':'';
    const dot=t.status==='completed'?'✓':(t.status==='live'?'🔴':'•');
    html+=`<button class="t3-tourbtn ${act}" onclick="select3x3Tour(${i})">${t.name.replace('Državc ','')} <span style="opacity:.6">${dot}</span></button>`;
  });
  html+='</div>';

  if(isLive){
    // ── TURNIR V TEKU: živ banner + tekme (v živo iz FIBA) ──
    const dateStr=tour.date?new Date(tour.date+'T00:00').toLocaleDateString('sl-SI',{weekday:'long',day:'numeric',month:'long'}):null;
    html+=`<div style="background:rgba(239,68,68,.10);border:1px solid rgba(239,68,68,.35);border-radius:14px;padding:14px 16px;margin:14px 0 20px;display:flex;align-items:center;gap:12px">
      <span style="font-size:1.1rem;display:inline-flex;align-items:center;gap:6px"><span style="width:9px;height:9px;border-radius:50%;background:#ef4444;display:inline-block;animation:livePulse 1.4s infinite"></span></span>
      <div><div style="font-family:var(--fh);font-weight:700;font-size:.92rem;color:#f87171">Turnir poteka v živo${dateStr?` · ${dateStr.charAt(0).toUpperCase()+dateStr.slice(1)}`:''}</div>
      <div style="font-size:.74rem;color:var(--mut);font-family:var(--fm);margin-top:2px">Rezultati se osvežujejo med turnirjem. Končni vrstni red bo viden po zaključku.</div></div>
    </div>`;
    html+=render3x3Games(tour);
  } else if(completed){
    // ── ODIGRAN TURNIR: podij + tekme ──
    const podium=tour.podium||[];
    if(podium.length>=3){
      const medal=['🥇','🥈','🥉'];
      html+=`<div style="font-family:var(--fm);font-size:.7rem;letter-spacing:.06em;color:var(--mut);text-transform:uppercase;font-weight:700;margin:6px 0 12px">Končni vrstni red · ${tour.name.replace('Državc ','')}</div>`;
      html+='<div class="t3-podium">';
      podium.slice(0,3).forEach((tn,i)=>{
        const col=['#fbbf24','#cbd5e1','#d8915b'][i];
        html+=`<div class="t3-pod-card" style="border-color:${col}44">
          <div style="font-size:1.6rem">${medal[i]}</div>
          <div style="font-family:var(--fh);font-weight:700;font-size:.9rem;margin-top:4px;color:${col}">${tn}</div>
        </div>`;
      });
      html+='</div>';
    }
    // tekme po fazah
    html+=render3x3Games(tour);
  } else if(hasGames){
    // ── TURNIR Z RAZPOREDOM (še ni rezultatov): datum + razpored tekem ──
    const dateStr=tour.date?new Date(tour.date+'T00:00').toLocaleDateString('sl-SI',{weekday:'long',day:'numeric',month:'long'}):null;
    html+=`<div style="background:rgba(124,31,160,.08);border:1px solid rgba(124,31,160,.25);border-radius:14px;padding:14px 16px;margin:14px 0 20px;display:flex;align-items:center;gap:12px">
      <span style="font-size:1.4rem">🗓️</span>
      <div><div style="font-family:var(--fh);font-weight:700;font-size:.92rem">${dateStr?dateStr.charAt(0).toUpperCase()+dateStr.slice(1):'Razpored'}</div>
      <div style="font-size:.74rem;color:var(--mut);font-family:var(--fm);margin-top:2px">Razpored objavljen · rezultati v živo med turnirjem.</div></div>
    </div>`;
    html+=render3x3Games(tour);
  } else {
    // ── PRIHAJAJOČI TURNIR: info + ekipe ──
    const dateStr=tour.date?new Date(tour.date+'T00:00').toLocaleDateString('sl-SI',{weekday:'long',day:'numeric',month:'long'}):null;
    html+=`<div style="background:rgba(124,31,160,.08);border:1px solid rgba(124,31,160,.25);border-radius:14px;padding:14px 16px;margin:14px 0 20px;display:flex;align-items:center;gap:12px">
      <span style="font-size:1.4rem">🗓️</span>
      <div><div style="font-family:var(--fh);font-weight:700;font-size:.92rem">${dateStr?dateStr.charAt(0).toUpperCase()+dateStr.slice(1):'Razpored — kmalu'}</div>
      <div style="font-size:.74rem;color:var(--mut);font-family:var(--fm);margin-top:2px">${dateStr?'Tekme in rezultati v živo med turnirjem.':'Tekme in rezultati se prikažejo, ko FIBA objavi razpored.'}</div></div>
    </div>`;
  }

  // ekipe — kartice s sestavami (vedno)
  html+='<div style="font-family:var(--fm);font-size:.7rem;letter-spacing:.06em;color:var(--mut);text-transform:uppercase;font-weight:700;margin:20px 0 12px">Ekipe in postave</div>';
  html+='<div class="t3-grid">';
  teams.forEach((team,i)=>{
    const pow=_t3TeamPower(team);
    const powPct=Math.max(6,Math.round(pow/maxPow*100));
    const players=[...team.players].sort((a,b)=>(b.rank||0)-(a.rank||0));
    const rankCol=i===0?'#fbbf24':i===1?'#cbd5e1':i===2?'#d8915b':'var(--mut)';
    html+=`<div class="t3-card">
      <div class="t3-card-head">
        <div style="display:flex;align-items:center;gap:10px;min-width:0">
          <span style="font-family:var(--fh);font-weight:800;font-size:1.1rem;color:${rankCol};min-width:22px">${i+1}</span>
          <span style="font-family:var(--fh);font-weight:700;font-size:1rem;min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap">${team.name}</span>
        </div>
        <div style="text-align:right;flex-shrink:0">
          <div style="font-family:var(--fs);font-weight:800;font-size:1rem;color:#a855f7">${_t3Fmt(pow)}</div>
          <div style="font-size:.6875rem;color:var(--mut);font-family:var(--fm);letter-spacing:.04em">FIBA MOČ</div>
        </div>
      </div>
      <div class="t3-powbar"><div style="width:${powPct}%;background:linear-gradient(90deg,#510861,#a855f7)"></div></div>
      <div class="t3-players">`;
    players.forEach(p=>{
      const ini=(p.first[0]||'')+(p.last[0]||'');
      const av=p.img?`<img src="${p.img}" class="t3-pl-img" onerror="this.replaceWith(Object.assign(document.createElement('div'),{className:'t3-pl-fb',textContent:'${ini}'}))">`:`<div class="t3-pl-fb">${ini}</div>`;
      html+=`<div class="t3-pl">
        ${av}
        <div style="min-width:0;flex:1">
          <div style="font-family:var(--fh);font-weight:600;font-size:.82rem;overflow:hidden;text-overflow:ellipsis;white-space:nowrap">${p.first} ${p.last}</div>
          <div style="font-size:.6875rem;color:var(--mut);font-family:var(--fm)">${p.age} let${p.rank>0?` · ${_t3Fmt(p.rank)} FIBA`:''}</div>
        </div>
      </div>`;
    });
    html+='</div></div>';
  });
  html+='</div>';
  wrap.innerHTML=html;
}

// Render tekem odigranega turnirja, grupiran po fazah
function render3x3Games(tour){
  const games=tour.games||[];
  if(!games.length)return '';
  const ROUND_NAMES={RR:'Skupinski del',L8:'Četrtfinale',SF:'Polfinale',F:'Finale',MSF:'Za 3. mesto'};
  const ROUND_ORDER=['F','SF','L8','MSF','RR'];
  // grupiraj
  const byRound={};
  games.forEach(g=>{(byRound[g.round]=byRound[g.round]||[]).push(g);});
  const anyScore=games.some(g=>g.hs!=null&&g.as!=null);
  let html=`<div style="font-family:var(--fm);font-size:.7rem;letter-spacing:.06em;color:var(--mut);text-transform:uppercase;font-weight:700;margin:22px 0 12px">${anyScore?'Rezultati tekem':'Razpored tekem'}</div>`;
  ROUND_ORDER.forEach(rc=>{
    const gs=byRound[rc]; if(!gs)return;
    html+=`<div class="t3-round-h">${ROUND_NAMES[rc]||rc}</div>`;
    // za skupine grupiraj po group
    if(rc==='RR'){
      const byGrp={};
      gs.forEach(g=>{(byGrp[g.group]=byGrp[g.group]||[]).push(g);});
      Object.keys(byGrp).sort().forEach(grp=>{
        html+=`<div style="font-size:.6875rem;color:var(--mut);font-family:var(--fm);margin:8px 0 4px;font-weight:600">Skupina ${grp}</div>`;
        byGrp[grp].forEach(g=>{html+=_t3GameRow(g);});
      });
    } else {
      gs.forEach(g=>{html+=_t3GameRow(g);});
    }
  });
  return html;
}

function _t3GameRow(g){
  const hasScore=g.hs!=null&&g.as!=null;
  const hw=g.hw, aw=g.aw;
  const sc=hasScore?`${g.hs} : ${g.as}`:(g.time||'—');
  const scCls=hasScore?'t3-game-score':'t3-game-score t3-game-time';
  const home=g.home||'—', away=g.away||'—';
  return `<div class="t3-game">
    <div class="t3-game-team" style="text-align:right;${hw?'font-weight:700':'opacity:.7'}">${home}</div>
    <div class="${scCls}">${sc}</div>
    <div class="t3-game-team" style="${aw?'font-weight:700':'opacity:.7'}">${away}</div>
  </div>`;
}

function renderPowerRanking(){
  const wrap=document.getElementById('power-wrap');
  if(!wrap)return;
  if(!P.length){wrap.innerHTML='<div class="empty">Naloži podatke</div>';return;}
  const teams=computeTeamPower();
  if(!teams.length){wrap.innerHTML='<div class="empty">Ni dovolj podatkov</div>';return;}

  const lgName=getLg().short||'';
  let html=`
    <div style="font-size:.82rem;color:var(--sub);font-family:var(--fm);margin-bottom:18px;line-height:1.5">
      Moč ekip: <strong>65% jakost postave</strong> (bElo igralcev + doprinos) in <strong>35% dejanski rezultati</strong> (ELO). Združi kakovost kadra in to, kdo zares zmaguje.
    </div>`;
  html+=drawTeamEloChart(teams.slice(0,5));

  const maxPow=teams[0].power, minPow=teams[teams.length-1].power;
  const powPct=p=>Math.max(8,Math.min(100,(p-minPow+2)/(maxPow-minPow+2)*100));

  // Trend forme iz zadnjih 5: primerjaj zadnji 2-3 s prejšnjima
  const formTrend=last5=>{
    if(!last5||last5.length<3)return '';
    const w=last5.filter(r=>r==='W').length;
    const recent=last5.slice(-2).filter(r=>r==='W').length; // zadnji 2 (last5 je star→nov? preveri)
    if(w>=4)return '<span style="color:#34d399">▲ vroča</span>';
    if(w<=1)return '<span style="color:#f87171">▼ mrzla</span>';
    return '<span style="color:var(--mut)">→ stabilna</span>';
  };

  // ─── Podij top 3 ekip ───
  const podOrder=[teams[1],teams[0],teams[2]];
  const podMeta=[{r:'2.',c:'#cbd5e1',cls:''},{r:'1.',c:'#fbbf24',cls:'gold'},{r:'3.',c:'#d8915b',cls:''}];
  html+='<div class="belo-podium power-podium">';
  podOrder.forEach((t,k)=>{
    if(!t)return;
    const tc=TEAM_COLORS[t.team]||'#10b981';
    const pm=podMeta[k];
    const formHtml=t.last5.map(r=>`<span style="display:inline-block;width:13px;height:13px;line-height:13px;text-align:center;border-radius:3px;font-size:.6875rem;font-weight:700;font-family:var(--fm);color:${r==='W'?'#22c55e':'var(--mut)'}">${r==='W'?'Z':'P'}</span>`).join(' ');
    html+=`<div class="belo-pod-card ${pm.cls}" style="--pod-c:${pm.c};--pod-grad:linear-gradient(160deg,${tc},transparent)" onclick="showTeamProfile('${t.team.replace(/'/g,"\\'")}')">
      <div class="belo-pod-rank">${pm.r} mesto</div>
      <div style="margin:0 auto 10px;width:56px;height:56px;display:flex;align-items:center;justify-content:center">${teamLogoHtml(t.team,52)}</div>
      <div class="belo-pod-name">${t.team}</div>
      <div class="belo-pod-team" style="justify-content:center">${t.record}</div>
      <div class="belo-pod-val">${t.power}</div>
      <div style="display:flex;gap:3px;justify-content:center;margin-top:8px;position:relative;z-index:1">${formHtml}</div>
    </div>`;
  });
  html+='</div>';

  // ─── Tabela 4+ ───
  html+='<div style="display:flex;flex-direction:column;gap:10px">';
  teams.slice(3).forEach((t,idx)=>{
    const i=idx+3;
    const c=TEAM_COLORS[t.team]||'#10b981';
    const oc=ovrColor(Math.round(t.power));
    const formHtml=t.last5.map(r=>`<span style="display:inline-block;width:16px;height:16px;line-height:16px;text-align:center;border-radius:4px;font-size:.6875rem;font-weight:700;font-family:var(--fm);color:${r==='W'?'#22c55e':'var(--mut)'}">${r==='W'?'Z':'P'}</span>`).join(' ');
    html+=`<div class="power-card" style="background:var(--card);border:1px solid var(--border);border-radius:14px;padding:16px 18px;cursor:pointer;display:flex;align-items:center;gap:16px" onclick="showTeamProfile('${t.team.replace(/'/g,"\\'")}')">
      <div style="font-family:var(--fh);font-weight:800;font-size:1.3rem;min-width:34px;text-align:center;color:var(--mut)">${i+1}</div>
      ${teamLogoHtml(t.team,42)}
      <div style="flex:1;min-width:0">
        <div style="font-family:var(--fh);font-weight:700;font-size:1rem;margin-bottom:3px">${t.team}</div>
        <div style="font-size:.6875rem;color:var(--mut);font-family:var(--fm);display:flex;align-items:center;gap:10px;flex-wrap:wrap">
          <span>${t.record}</span>
          <span style="display:flex;gap:3px;align-items:center">${formHtml||'—'}</span>
        </div>
      </div>
      <div style="text-align:right;min-width:90px">
        <div style="font-family:var(--fs);font-weight:800;font-size:1.5rem;color:${oc}">${t.power}</div>
        <div style="font-size:.6875rem;color:var(--mut);font-family:var(--fm);letter-spacing:.05em">MOČ POSTAVE</div>
        <div style="font-size:.6875rem;color:var(--mut);font-family:var(--fm);margin-top:3px">kader ${t.kaderPower} · ${formTrend(t.last5)}</div>
      </div>
    </div>`;
  });
  html+='</div>';
  wrap.innerHTML=html;
}

function renderBElo(){
  const wrap=document.getElementById('belo-wrap');
  if(!wrap)return;
  if(!P.length){wrap.innerHTML='<div class="empty">Naloži podatke</div>';return;}
  const {ratings,meta}=computeBElo();
  const arr=Object.entries(ratings).map(([pid,be])=>({pid:parseInt(pid),be,...meta[pid]}))
    .filter(x=>x.games>=3) // vsaj 3 tekme za relevantnost
    .sort((a,b)=>b.be-a.be);

  // Predikcija moči ekip
  const teams=[...new Set(arr.map(x=>normalizeTeamName(x.team)))];
  const teamStr=teams.map(t=>({team:t,str:predictTeamStrength(t)})).filter(x=>x.str).sort((a,b)=>b.str-a.str);

  let html=`
    <div style="font-size:.82rem;color:var(--sub);font-family:var(--fm);margin-bottom:14px;line-height:1.5">
      <strong>bElo</strong> (Blažev ELO) meri prispevek igralca k uspehu ekipe — neodvisno od soigralcev. Zvezda v šibki ekipi je nagrajena, balast v močni ne. Začne pri 1500, gradi se čez sezono (vključno s končnico, ki šteje več). Uporabno za napoved moči ekip.
    </div>
    <details class="belo-how">
      <summary>Kako se bElo računa? &nbsp;›</summary>
      <div class="belo-how-body">
        <p><strong>Izhodišče.</strong> Vsak igralec začne pri <b>1500</b> (povprečje lige). Po vsaki odigrani tekmi se ocena posodobi — gor ali dol — glede na dva dejavnika.</p>
        <p><strong>1 · Ekipni izid, utežen z osebnim prispevkom.</strong> Če ekipa zmaga, dobi največ <b>nosilec</b> (igralec z velikim deležem ekipne učinkovitosti), <b>potnik</b> (malo minut/učinka) malo. Ob porazu je obratno — nosilec je bolj kaznovan, potnik manj, ker ni bil glavni krivec. Tako en zvezdnik ne »potuje« gor zgolj zato, ker ima dobre soigralce.</p>
        <p><strong>2 · Jakost nasprotnika.</strong> Zmaga proti močnejši ekipi (višji ekipni ELO) prinese več kot zmaga proti šibkejši. Pričakovan izid se računa po klasični ELO formuli iz razlike v moči ekip.</p>
        <p><strong>3 · Individualna kakovost.</strong> Poleg izida šteje, <i>kako dobro</i> je igralec igral — meri se po EFE (KZS učinkovitost) v primerjavi z ligaškim povprečjem. Nadpovprečna predstava doda točke, podpovprečna jih odvzame (kapica ±12, da se prepreči »nabijanje« statistike).</p>
        <p><strong>Končnica šteje več.</strong> Tekme rednega dela imajo težo K=24, končnica K=32 — pomembne tekme bolj premaknejo oceno.</p>
        <p><strong>Lige brez polne statistike (3. SKL).</strong> Kjer ni EFE, se kot merilo kakovosti uporabijo <b>točke</b> namesto EFE.</p>
        <p style="color:var(--mut)">Skala (groba): pod 1490 = pod povprečjem · 1490–1550 dober · 1550–1620 odličen · 1620–1700 zelo dober · nad 1700 elita.</p>
      </div>
    </details>`;

  // Tier sidro (pomaga uporabniku brati vrednost)
  const tierOf=(be)=> be>=1700?{l:'ELITA',c:TIER_COLORS.elita}:be>=1620?{l:'ODLIČEN',c:TIER_COLORS.odlicen}:be>=1550?{l:'DOBER',c:TIER_COLORS.dober}:be>=1490?{l:'POVPREČEN',c:TIER_COLORS.povprecen}:{l:'POD POVP.',c:TIER_COLORS.pod};
  const maxBe=arr.length?arr[0].be:1700;
  const minBe=arr.length?Math.min(1450,arr[arr.length-1].be):1450;
  const barPct=(be)=>Math.max(6,Math.min(100,(be-minBe)/(maxBe-minBe||1)*100));

  // ─── Podij top 3 ───
  html+='<div class="sec-head" style="--sh-c:#fbbf24;font-size:.9rem">Najmočnejši igralci</div>';
  const podOrder=[arr[1],arr[0],arr[2]]; // 2-1-3 razpored (zmagovalec v sredini)
  const podMeta=[{r:'2. MESTO',c:'#cbd5e1',cls:''},{r:'1. MESTO',c:'#fbbf24',cls:'gold'},{r:'3. MESTO',c:'#d8915b',cls:''}];
  html+='<div class="belo-podium">';
  podOrder.forEach((x,k)=>{
    if(!x)return;
    const tc=TEAM_COLORS[x.team]||'#888';
    const pm=podMeta[k];
    const ph=playerPhotoUrl(x.pid);
    const ini=(x.name||'').split(' ').map(w=>w[0]).join('').slice(0,2);
    const pIdx=P.findIndex(z=>z[F.pid]===x.pid);
    const photo=ph?`<img src="${ph}" class="belo-pod-photo" style="--pod-c:${pm.c}" onerror="_ppPhotoErr(this,'${ini}',64)">`:`<div class="belo-pod-photo-fb" style="--pod-c:${pm.c};background:${tc}33;color:${tc}">${ini}</div>`;
    html+=`<div class="belo-pod-card ${pm.cls}" style="--pod-c:${pm.c};--pod-grad:linear-gradient(160deg,${tc},transparent)" onclick="showPlayer(${pIdx})">
      <div class="belo-pod-rank">${pm.r}</div>
      ${photo}
      <div class="belo-pod-name">${x.name}</div>
      <div class="belo-pod-team">${teamLogoHtml(x.team,16)}${TEAM_SHORT[x.team]||x.team}</div>
      <div class="belo-pod-val">${x.be}</div>
    </div>`;
  });
  html+='</div>';

  // ─── Tabela 4-25 z barom moči in tier ───
  html+='<div style="overflow-x:auto;border-radius:14px;border:1px solid var(--border);margin-bottom:28px"><table class="standings-table"><thead><tr><th>M</th><th style="text-align:left">IGRALEC</th><th>EKIPA</th><th>TEKEM</th><th style="text-align:left">MOČ</th><th style="color:#fbbf24">bElo ★</th></tr></thead><tbody>';
  arr.slice(3,25).forEach((x,i)=>{
    const rank=i+4;
    const tc=TEAM_COLORS[x.team]||'#888';
    const ph=playerPhotoUrl(x.pid);
    const ini=(x.name||'').split(' ').map(w=>w[0]).join('').slice(0,2);
    const av=ph?`<img src="${ph}" class="rec-avatar" style="width:30px;height:34px" onerror="this.outerHTML='<span class=&quot;rec-avatar-fb&quot; style=&quot;width:30px;height:34px;background:${tc}33;color:${tc}&quot;>${ini}</span>'">`:`<span class="rec-avatar-fb" style="width:30px;height:34px;background:${tc}33;color:${tc}">${ini}</span>`;
    const pIdx=P.findIndex(z=>z[F.pid]===x.pid);
    const tier=tierOf(x.be);
    html+=`<tr onclick="showPlayer(${pIdx})" style="cursor:pointer">
      <td style="text-align:center;color:var(--mut)">${rank}</td>
      <td><div style="display:flex;align-items:center;gap:9px">${av}<span style="font-weight:600">${x.name}</span></div></td>
      <td style="font-size:.72rem"><div style="display:flex;align-items:center;gap:6px">${teamLogoHtml(x.team,18)}${TEAM_SHORT[x.team]||x.team}</div></td>
      <td style="text-align:center;color:var(--mut)">${x.games}</td>
      <td class="belo-bar-cell"><span class="belo-tier" style="background:${tier.c}22;color:${tier.c}">${tier.l}</span><div class="belo-bar-track"><div class="belo-bar-fill" style="width:${barPct(x.be)}%;background:${tier.c}"></div></div></td>
      <td style="text-align:center;font-weight:800;color:#fbbf24;font-size:1.05rem">${x.be}</td>
    </tr>`;
  });
  html+='</tbody></table></div>';

  // Predicted team strength
  html+='<div class="sec-head" style="--sh-c:#3b82f6;font-size:.9rem">Napovedana moč ekip <span style="font-size:.7rem;color:var(--mut);font-weight:400">(povprečje bElo postave)</span></div>';
  html+='<div style="display:grid;grid-template-columns:repeat(auto-fill,minmax(240px,1fr));gap:10px">';
  teamStr.forEach((t,i)=>{
    const tc=TEAM_COLORS[t.team]||'#888';
    html+=`<div style="background:var(--card);border:1px solid var(--border);border-left:1px solid var(--border);border-radius:12px;padding:14px 16px;display:flex;align-items:center;gap:12px;cursor:pointer" onclick="showTeamProfile('${t.team.replace(/'/g,"\\'")}')">
      <div style="font-family:var(--fh);font-size:1.1rem;font-weight:800;color:var(--mut);min-width:24px">${i+1}</div>
      ${teamLogoHtml(t.team,32)}
      <div style="flex:1"><div style="font-weight:700;font-size:.9rem">${t.team}</div></div>
      <div style="font-family:var(--fs);font-weight:800;color:#3b82f6;font-size:1.2rem">${t.str}</div>
    </div>`;
  });
  html+='</div>';

  wrap.innerHTML=html;
  requestAnimationFrame(()=>activateCounters(wrap));
}

let _h2hA=null,_h2hB=null;
function renderH2HTab(){
  const wrap=document.getElementById('h2htab-wrap');
  if(!wrap)return;
  if(!allMatches.length){wrap.innerHTML='<div class="empty">Naloži podatke</div>';return;}
  // Vedno dejanske ekipe iz odigranih tekem (najbolj zanesljivo)
  const teams=[...new Set(allMatches.filter(m=>m.firstTeamName&&m.secondTeamName).flatMap(m=>[m.firstTeamName,m.secondTeamName]))].sort();
  if(!teams.length){wrap.innerHTML='<div class="empty">Ni ekip</div>';return;}
  // Privzeto par zadnje odigrane tekme — prej prvi dve ekipi po abecedi, ki se
  // praviloma se nista srecali, zato je zavihek vedno odprl prazno stanje.
  if(!_h2hA||!teams.includes(_h2hA)||!_h2hB||!teams.includes(_h2hB)){
    const zadnja=allMatches.filter(m=>m.status==='FINISHED').sort((a,b)=>new Date(b.dateTime)-new Date(a.dateTime))[0];
    if(zadnja){_h2hA=zadnja.firstTeamName;_h2hB=zadnja.secondTeamName;}
    else{_h2hA=teams[0];_h2hB=teams[1]||teams[0];}
  }

  const opt=(sel)=>teams.map(t=>`<option value="${t}" ${t===sel?'selected':''}>${t}</option>`).join('');

  let html=`
    <div style="display:flex;gap:12px;align-items:center;justify-content:center;flex-wrap:wrap;margin-bottom:24px">
      <select id="h2h-a" onchange="_h2hA=this.value;renderH2HTab()" style="background:var(--card2);border:1px solid var(--border2);border-radius:11px;padding:11px 16px;color:var(--text);font-family:var(--fh);font-size:.9rem;font-weight:600;cursor:pointer">${opt(_h2hA)}</select>
      <span style="font-family:var(--fh);font-weight:800;color:var(--mut)">VS</span>
      <select id="h2h-b" onchange="_h2hB=this.value;renderH2HTab()" style="background:var(--card2);border:1px solid var(--border2);border-radius:11px;padding:11px 16px;color:var(--text);font-family:var(--fh);font-size:.9rem;font-weight:600;cursor:pointer">${opt(_h2hB)}</select>
    </div>`;

  if(_h2hA===_h2hB){wrap.innerHTML=html+'<div class="empty">Izberi dve različni ekipi</div>';return;}

  const cA=TEAM_COLORS[_h2hA]||'#f97316', cB=TEAM_COLORS[_h2hB]||'#3b82f6';
  // Medsebojne tekme
  const h2hMatches=allMatches.filter(m=>m.status==='FINISHED'&&
    ((m.firstTeamName===_h2hA&&m.secondTeamName===_h2hB)||(m.firstTeamName===_h2hB&&m.secondTeamName===_h2hA)))
    .sort((a,b)=>new Date(b.dateTime)-new Date(a.dateTime));
  let winA=0,winB=0,ptsA=0,ptsB=0;
  h2hMatches.forEach(m=>{
    const aHome=m.firstTeamName===_h2hA;
    const sA=aHome?m.firstTeamScore:m.secondTeamScore, sB=aHome?m.secondTeamScore:m.firstTeamScore;
    ptsA+=sA;ptsB+=sB;
    if(sA>sB)winA++;else winB++;
  });

  // Team season stats
  const teamStats=(name)=>{
    const ms=allMatches.filter(m=>m.status==='FINISHED'&&m.competitions?.[0]?.competitionPhaseName==='Redni del'&&(m.firstTeamName===name||m.secondTeamName===name));
    let w=0,pf=0,pa=0;
    ms.forEach(m=>{const home=m.firstTeamName===name;const f=home?m.firstTeamScore:m.secondTeamScore,a=home?m.secondTeamScore:m.firstTeamScore;pf+=f;pa+=a;if(f>a)w++;});
    let elo=1500,str=1500;
    try{elo=computeElo().ratings[name]||1500;}catch(e){}
    try{str=predictTeamStrength(name)||elo;}catch(e){str=elo;}
    return {games:ms.length,w,l:ms.length-w,ppg:ms.length?(pf/ms.length):0,papg:ms.length?(pa/ms.length):0,elo,str};
  };
  const sA=teamStats(_h2hA), sB=teamStats(_h2hB);

  // VS hero
  html+=`<div class="h2h-vs" style="display:grid;grid-template-columns:minmax(0,1fr) auto minmax(0,1fr);gap:16px;align-items:center;background:var(--card);border:1px solid var(--border);border-radius:18px;padding:24px;margin-bottom:20px">
    <div style="text-align:center">
      ${teamLogoHtml(_h2hA,64)}
      <div style="font-family:var(--fh);font-weight:800;font-size:1.1rem;color:${cA};margin-top:10px">${_h2hA}</div>
    </div>
    <div style="text-align:center">
      <div style="font-family:var(--fs);font-size:2.6rem;font-weight:800;line-height:1"><span style="color:${cA}">${winA}</span><span style="color:var(--mut);font-size:1.6rem"> : </span><span style="color:${cB}">${winB}</span></div>
      <div style="font-size:.6875rem;color:var(--mut);font-family:var(--fm);letter-spacing:.1em;margin-top:4px">MEDSEBOJNE</div>
    </div>
    <div style="text-align:center">
      ${teamLogoHtml(_h2hB,64)}
      <div style="font-family:var(--fh);font-weight:800;font-size:1.1rem;color:${cB};margin-top:10px">${_h2hB}</div>
    </div>
  </div>`;

  // Comparison bars
  const cmpRow=(label,va,vb,suf='',dec=1)=>{
    va=Number(va)||0; vb=Number(vb)||0;
    const max=Math.max(va,vb,0.01);
    const pa=Math.max(va/max*100,0), pb=Math.max(vb/max*100,0);
    const aWins=va>vb, bWins=vb>va;
    return `<div style="margin-bottom:var(--sp-4)">
      <div style="display:flex;justify-content:space-between;align-items:baseline;font-size:var(--t-sm);margin-bottom:6px">
        <span style="font-weight:800;color:${cA};font-variant-numeric:tabular-nums">${va.toFixed(dec)}${suf}</span>
        <span style="color:var(--mut);font-family:var(--fm);font-size:var(--t-xs);letter-spacing:.04em;text-transform:uppercase">${label}</span>
        <span style="font-weight:800;color:${cB};font-variant-numeric:tabular-nums">${vb.toFixed(dec)}${suf}</span>
      </div>
      <div style="display:flex;gap:3px;height:10px">
        <div style="flex:1;display:flex;justify-content:flex-end;background:var(--card2);border-radius:5px 0 0 5px;overflow:hidden">
          <div style="width:${pa}%;background:${cA};border-radius:5px 0 0 5px;opacity:${aWins?1:.45};transition:width .5s cubic-bezier(.2,.8,.2,1)"></div>
        </div>
        <div style="flex:1;display:flex;justify-content:flex-start;background:var(--card2);border-radius:0 5px 5px 0;overflow:hidden">
          <div style="width:${pb}%;background:${cB};border-radius:0 5px 5px 0;opacity:${bWins?1:.45};transition:width .5s cubic-bezier(.2,.8,.2,1)"></div>
        </div>
      </div>
    </div>`;
  };
  html+='<div style="background:var(--card);border:1px solid var(--border);border-radius:16px;padding:20px;margin-bottom:20px">';
  html+='<div style="font-size:var(--t-xs);color:var(--mut);font-family:var(--fm);text-align:center;margin-bottom:var(--sp-4);letter-spacing:.04em">PRIMERJAVA V REDNEM DELU SEZONE</div>';
  html+=cmpRow('Zmag v rednem delu',sA.w,sB.w,'',0);
  html+=cmpRow('Porazov',sA.l,sB.l,'',0);
  html+=cmpRow('Točk na tekmo',sA.ppg,sB.ppg);
  html+=cmpRow('Prejetih na tekmo',sA.papg,sB.papg);
  html+=cmpRow('ELO rating',sA.elo,sB.elo,'',0);
  html+=cmpRow('bElo moč ekipe',sA.str,sB.str,'',0);
  html+='</div>';

  // Match history
  if(h2hMatches.length){
    html+='<div class="sec-head" style="--sh-c:var(--acc);font-size:.9rem">Medsebojne tekme</div>';
    html+='<div style="display:flex;flex-direction:column;gap:8px">';
    h2hMatches.forEach(m=>{
      const date=new Date(m.dateTime).toLocaleDateString('sl',{day:'numeric',month:'short',year:'numeric'});
      const aHome=m.firstTeamName===_h2hA;
      const scoreA=aHome?m.firstTeamScore:m.secondTeamScore,scoreB=aHome?m.secondTeamScore:m.firstTeamScore;
      const aw=scoreA>scoreB;
      html+=`<div style="background:var(--card);border:1px solid var(--border);border-radius:10px;padding:12px 16px;display:flex;align-items:center;justify-content:space-between;cursor:pointer" onclick="openMatch(${m.id})">
        <span style="font-size:.7rem;color:var(--mut);font-family:var(--fm);min-width:90px">${date}</span>
        <span style="font-family:var(--fs);font-weight:800"><span style="color:${aw?cA:'var(--mut)'}">${scoreA}</span> : <span style="color:${!aw?cB:'var(--mut)'}">${scoreB}</span></span>
        <span style="font-size:.6875rem;color:var(--mut);min-width:90px;text-align:right">${getRoundLabel(m)}</span>
      </div>`;
    });
    html+='</div>';
  } else {
    html+='<div class="empty">Ni medsebojnih tekem v tej sezoni</div>';
  }

  wrap.innerHTML=html;
}

function renderSeznum(){
  const wrap=document.getElementById('seznum-wrap');
  if(!wrap)return;
  if(!P.length){wrap.innerHTML='<div class="empty">Naloži podatke</div>';return;}
  const finished=allMatches.filter(m=>m.status==='FINISHED');
  const rd=finished.filter(m=>m.competitions?.[0]?.competitionPhaseName==='Redni del');
  const totalPts=finished.reduce((s,m)=>s+(m.firstTeamScore||0)+(m.secondTeamScore||0),0);
  const avgPts=finished.length?(totalPts/finished.length):0;
  // highest scoring game
  let hi=null,hiV=0;
  finished.forEach(m=>{const t=(m.firstTeamScore||0)+(m.secondTeamScore||0);if(t>hiV){hiV=t;hi=m;}});
  // biggest blowout
  let bw=null,bwD=0;
  finished.forEach(m=>{const d=Math.abs((m.firstTeamScore||0)-(m.secondTeamScore||0));if(d>bwD){bwD=d;bw=m;}});
  // total players, teams
  const nTeams=new Set(rd.flatMap(m=>[m.firstTeamName,m.secondTeamName])).size;
  // top scorer (season)
  const lp=getLeaguePlayers();
  const topScorer=[...lp].sort((a,b)=>b[F.toc]/Math.max(b[F.T],1)-a[F.toc]/Math.max(a[F.T],1))[0];
  const topEfe=[...lp].sort((a,b)=>b[F.efe]/Math.max(b[F.T],1)-a[F.efe]/Math.max(a[F.T],1))[0];
  // best bElo
  const {ratings,meta}=computeBElo();
  const beArr=Object.entries(ratings).map(([pid,be])=>({pid:parseInt(pid),be,...meta[pid]})).filter(x=>x.games>=3).sort((a,b)=>b.be-a.be);
  const topBe=beArr[0];

  const stat=(icon,val,label,color)=>`<div style="background:var(--card);border:1px solid var(--border);border-radius:16px;padding:20px;text-align:center">
    <div style="font-family:var(--fd);font-size:2.4rem;font-weight:700;line-height:1">${val}</div>
    <div style="font-size:.78rem;color:var(--mut);margin-top:6px">${label}</div>
  </div>`;

  let html=``;

  // Stat grid
  html+='<div style="display:grid;grid-template-columns:repeat(auto-fill,minmax(150px,1fr));gap:12px;margin-bottom:28px">';
  html+=stat('🏀',finished.length,'odigranih tekem');
  html+=stat('🔢',totalPts.toLocaleString('sl'),'skupaj točk');
  html+=stat('📊',avgPts.toFixed(1),'točk/tekmo','#3b82f6');
  html+=stat('🏆',nTeams,'ekip','#a855f7');
  html+='</div>';

  // Highlight cards
  const hcard=(title,color,content)=>`<div style="background:var(--card);border:1px solid var(--border);border-left:1px solid var(--border);border-radius:14px;padding:18px 20px;margin-bottom:12px">
    <div style="font-size:.6875rem;color:${color};font-family:var(--fm);letter-spacing:.1em;text-transform:uppercase;font-weight:700;margin-bottom:10px">${title}</div>
    ${content}</div>`;

  html+='<div class="sec-head" style="--sh-c:#fbbf24;font-size:.9rem">Vrhunci</div>';

  if(hi){
    const d=new Date(hi.dateTime).toLocaleDateString('sl',{day:'numeric',month:'short'});
    html+=hcard('Najbolj košarkarska tekma','#f97316',
      `<div style="display:flex;flex-wrap:wrap;align-items:center;gap:6px 10px;cursor:pointer" onclick="openMatch(${hi.id})">
        ${teamLogoHtml(hi.firstTeamName,28)}<span style="font-weight:700">${hi.firstTeamName}</span>
        <span style="font-family:var(--fs);font-weight:800;color:var(--acc)">${hi.firstTeamScore}:${hi.secondTeamScore}</span>
        <span style="font-weight:700">${hi.secondTeamName}</span>${teamLogoHtml(hi.secondTeamName,28)}
        <span style="margin-left:auto;font-family:var(--fs);font-weight:800;font-size:1.3rem;color:#f97316">${hiV}</span>
        <span style="font-size:.7rem;color:var(--mut)">točk</span>
      </div>`);
  }
  if(bw){
    const win=bw.firstTeamScore>bw.secondTeamScore?bw.firstTeamName:bw.secondTeamName;
    html+=hcard('Največja razlika','#ef4444',
      `<div style="display:flex;flex-wrap:wrap;align-items:center;gap:6px 10px;cursor:pointer" onclick="openMatch(${bw.id})">
        ${teamLogoHtml(win,28)}<span style="font-weight:700">${win}</span>
        <span style="margin-left:auto;font-family:var(--fs);font-weight:800;font-size:1.3rem;color:#ef4444">+${bwD}</span>
        <span style="font-size:.7rem;color:var(--mut)">razlike</span>
      </div>`);
  }

  // Player leaders
  html+='<div class="sec-head" style="--sh-c:#10b981;font-size:.9rem;margin-top:24px">Vodilni igralci</div>';
  const plead=(p,val,label,color)=>{
    if(!p)return '';
    const pIdx=P.findIndex(z=>z[F.pid]===p.pid||z[F.pid]===p[F.pid]);
    const pid=p.pid||p[F.pid], name=p.name||p[F.name], team=p.team||p[F.team];
    const ph=playerPhotoUrl(pid);const ini=(name||'').split(' ').map(w=>w[0]).join('').slice(0,2);
    const av=ph?`<img src="${ph}" class="rec-avatar" onerror="this.outerHTML='<span class=&quot;rec-avatar-fb&quot; style=&quot;background:${color}33;color:${color}&quot;>${ini}</span>'">`:`<span class="rec-avatar-fb" style="background:${color}33;color:${color}">${ini}</span>`;
    return `<div style="background:var(--card);border:1px solid var(--border);border-left:1px solid var(--border);border-radius:12px;padding:14px 16px;display:flex;align-items:center;gap:12px;margin-bottom:10px;cursor:pointer" onclick="showPlayer(${pIdx})">
      ${av}
      <div style="flex:1"><div style="font-weight:700">${name}</div><div style="font-size:.7rem;color:var(--mut)">${label}</div></div>
      <div style="font-family:var(--fs);font-weight:800;font-size:1.3rem;color:${color}">${val}</div>
    </div>`;
  };
  if(topScorer)html+=plead(topScorer,(topScorer[F.toc]/Math.max(topScorer[F.T],1)).toFixed(1),'Največ točk na tekmo','#f97316');
  if(topEfe)html+=plead(topEfe,(topEfe[F.efe]/Math.max(topEfe[F.T],1)).toFixed(1),'Najvišja efektivnost','#10b981');
  if(topBe)html+=plead(topBe,topBe.be,'Najvišji bElo (moč igralca)','#fbbf24');

  wrap.innerHTML=html;
  requestAnimationFrame(()=>activateCounters(wrap));
}
// Prednost domacega igrisca v ELO tockah. Ni trdo zapisana: ob vsakem zagonu
// Akcije jo scripts/backtest_napovedi.py znova izmeri na VSEH odigranih
// tekmah (tudi tekoce sezone) in zapise v napovedi_tocnost.json. Z vsako
// odigrano tekmo je vzorec vecji in ocena natancnejsa — model se uci naprej.
// Spodnja vrednost velja le, dokler se datoteka ne nalozi.
let HOME_ELO = 60;
function eloWinProb(r1,r2){return 1/(1+10**((r2-r1)/400));}
function liveWinProb(r1,r2,s1,s2,elapsed){
  const eloP=eloWinProb(r1,r2),remaining=Math.max(0,2400-elapsed),tF=remaining/2400;
  const scoreP=1/(1+Math.exp(-(s1-s2)*0.15*(1-tF*0.5)));
  return Math.min(0.98,Math.max(0.02,eloP*tF+scoreP*(1-tF)));
}
function resetElo(){_eloRatings=null;}
function switchMatchTab(btn,panelId){
  document.querySelectorAll('.mo-tab').forEach(b=>b.classList.remove('active'));
  document.querySelectorAll('.mo-tab-panel').forEach(p=>p.style.display='none');
  btn.classList.add('active');
  const panel=document.getElementById(panelId);
  if(panel)panel.style.display='block';
  if(panelId==='mo-tab-pbp') ensurePbpPanel();
  if(panelId==='mo-tab-meti') kartaTekme(panel.dataset.mid);
}

// Play-by-play napolnimo sele ob kliku. openMatch() ga pripravi samo, kadar
// boxscorea ni; pri koncanih tekmah je boxscore tam, gumb pa zdaj obstaja —
// brez tega bi plosca ostala na "Nalagam play-by-play...".
let _pbpPanelBusy=false;
async function ensurePbpPanel(){
  const sec=document.getElementById('pbp-section');
  if(!sec || sec.dataset.filled==='1' || _pbpPanelBusy) return;
  const mi=(typeof allMatches!=='undefined'&&allMatches)?allMatches.find(m=>m.id===liveMatchId):null;
  if(!mi) return;
  _pbpPanelBusy=true;
  try{
    let ev=livePbpCache[liveMatchId];
    // Za koncane tekme imamo PBP shranjen pri sebi (liga*_pbp.json). Prej smo
    // tudi zanje hodili na FIBA prek posrednika — pocasneje, porablja kvoto in
    // odpove, kadar posrednik ni dosegljiv. Shranjeni vir je isti podatek.
    if((!ev||!ev.length) && mi.status==='FINISHED'){
      if(!pbpLoaded) await new Promise(r=>{ loadPBPData(); const t=setInterval(()=>{ if(pbpLoaded){clearInterval(t);r();} },150); setTimeout(()=>{clearInterval(t);r();},8000); });
      const shr=(pbpData[liveMatchId]||{}).pbp;
      if(shr&&shr.length) ev=shr.filter(e=>e.actionType!=='substitution'&&e.actionType!=='starter').map(e=>({
        period:e.period, gt:e.gt||'', action:e.actionType, sub:e.subType||'',
        success:e.success, player:((e.firstName||'')+' '+(e.familyName||'')).trim(),
        tno:e.tno, s1:e.s1, s2:e.s2
      }));
    }
    if(!ev||!ev.length) ev=await fetchLivePbp(mi);
    if(ev&&ev.length) livePbpCache[liveMatchId]=ev;
    const t1=mi.firstTeamName,t2=mi.secondTeamName;
    const c1=TEAM_COLORS[normalizeTeamName(t1)]||'#f97316';
    const c2=TEAM_COLORS[normalizeTeamName(t2)]||'#3b82f6';
    const ls=(typeof liveScores!=='undefined'&&liveScores[liveMatchId])||{};
    sec.innerHTML = (ev&&ev.length) ? renderPbpFeed(ev,t1,t2,c1,c2,ls) : fibaFallbackHtml(mi);
    sec.dataset.filled='1';
  }catch(e){
    sec.innerHTML = fibaFallbackHtml(mi);
    sec.dataset.filled='1';
  }finally{ _pbpPanelBusy=false; }
}
function renderEloTable(){
  const wrap=document.getElementById('elo-wrap');
  if(!wrap||!allMatches.length)return;
  const {ratings}=computeElo();
  const sorted=Object.entries(ratings).sort((a,b)=>b[1]-a[1]);
  const maxE=sorted[0]?.[1]||1700,minE=sorted[sorted.length-1]?.[1]||1300;
  // Smer A: brez medalj in barv ekip — ekipo pove logotip, poudarek ima le prvi.
  wrap.innerHTML='<div class="vrst-tabela">'+sorted.map(([team,elo],i)=>{
    const pct=Math.round((elo-minE)/(Math.max(maxE-minE,1))*100);
    const wp=Math.round(eloWinProb(elo,1500)*100);
    return '<div class="vrst">'
      +'<span class="rang'+(i===0?' prvi':'')+'">'+(i+1)+'</span>'
      +teamLogoHtml(team,22)
      +'<span class="vrst-ime team-clickable" onclick="showTeamProfile(\''+team.replace(/'/g,"\\'")+'\')">'+team+'</span>'
      +'<div class="vrst-bar"><div class="elo-bar-fill" style="width:'+pct+'%"></div></div>'
      +'<span class="vr" data-count="'+elo+'">'+elo+'</span>'
      +'<span class="vrst-op">'+wp+' % proti povp.</span>'
      +'</div>';
  }).join('')+'</div>';
  requestAnimationFrame(()=>activateCounters(wrap));
}
// ═══════════════════════════════════════════════════
// NAPOVEDI — prihajajoče tekme z verjetnostjo zmage
// Blend: ekipni ELO (rezultati) + bElo postave (kakovost igralcev)
// ═══════════════════════════════════════════════════
function predictWinProb(t1,t2){
  const n1=normalizeTeamName(t1),n2=normalizeTeamName(t2);
  const {ratings}=computeElo();
  const e1=ratings[n1]||ratings[t1]||1500, e2=ratings[n2]||ratings[t2]||1500;
  // bElo moč postave (lahko null če premalo podatkov)
  let b1=null,b2=null;
  try{b1=predictTeamStrength(n1);}catch(e){}
  try{b2=predictTeamStrength(n2);}catch(e){}
  // Blend: 60% ELO + 40% bElo (če bElo na voljo za obe), sicer čisti ELO
  let s1=e1,s2=e2;
  if(b1!=null&&b2!=null){s1=0.6*e1+0.4*b1; s2=0.6*e2+0.4*b2;}
  // Prednost domacega igrisca. Model je prej napovedoval brez nje in je
  // domace dosledno podcenjeval: pri napovedi 55 % so dejansko zmagali v
  // 73 % primerov, pri 74 % celo v 96 %. Vrednost ni ugibana — iz 58,5 %
  // domacih zmag v sezoni 2025/26 sledi 60 tock ELO, in prav pri 60 je bil
  // Brier na 383 tekmah najnizji (0.2070 -> 0.1991, zadetost 68,4 % -> 70,8 %).
  // Glej scripts/backtest_napovedi.py.
  const p1=eloWinProb(s1+HOME_ELO, s2);
  return {p1:Math.round(p1*100),p2:Math.round((1-p1)*100),e1:Math.round(e1),e2:Math.round(e2),b1,b2,blended:(b1!=null&&b2!=null)};
}

// Natancnost modela beremo iz data/napovedi_tocnost.json, ki ga ob vsakem
// zagonu zapise scripts/backtest_napovedi.py. Tako stevilka ne zastara in je
// ni treba vzdrzevati rocno.
let _tocnost;
async function nalozoTocnost(){
  const el = () => document.getElementById('nap-tocnost');
  if(_tocnost === undefined || _tocnost === null){
    try{
      const r = await fetch(GITHUB_RAW+'/napovedi_tocnost.json',{cache:'no-cache'});
      _tocnost = r.ok ? await r.json() : null;
    }catch(e){ _tocnost = null; }
  }
  // renderNapovedi() poklice to funkcijo se PREDEN zapise svoj html, zato
  // #nap-tocnost takrat se ne obstaja. Prej je to resevala zamuda pri zajemu;
  // odkar je podatek ze nalozen, zamude ni vec — pocakamo en obrat zanke.
  await Promise.resolve();
  const d = _tocnost, t = el();
  if(!t || !d) return;
  t.innerHTML = `<div class="pregled-card" style="--pc:#a855f7;cursor:default;margin-bottom:18px">
    <div class="pregled-card-h">Kako dober je ta model</div>
    <div style="display:flex;gap:26px;flex-wrap:wrap;align-items:flex-end">
      <div><div style="font-family:var(--fs);font-size:1.9rem;font-weight:700;color:#a855f7">${d.zadetost}%</div>
        <div style="font-size:.6875rem;color:var(--mut);letter-spacing:.1em;text-transform:uppercase">zadetih napovedi</div></div>
      <div><div style="font-family:var(--fs);font-size:1.9rem;font-weight:700">${d.brier}</div>
        <div style="font-size:.6875rem;color:var(--mut);letter-spacing:.1em;text-transform:uppercase">Brier (0,25 = kovanec)</div></div>
      <div><div style="font-family:var(--fs);font-size:1.9rem;font-weight:700;color:var(--sub)">${d.domacihZmag}%</div>
        <div style="font-size:.6875rem;color:var(--mut);letter-spacing:.1em;text-transform:uppercase">zmag domačih</div></div>
    </div>
    <div style="font-size:.6875rem;color:var(--mut);font-family:var(--fm);margin-top:12px;line-height:1.5">
      Preverjeno na ${d.tekem} tekmah 1., 2. in 3. SKL (${_oznakaSezon(d.sezone||d.sezona)}). Vsaka napoved je bila izračunana
      samo iz tekem, odigranih pred njo — torej tako, kot bi jo model dal takrat.
      Za primerjavo: kdor bi vedno tipal na domače, bi zadel ${d.domacihZmag} %.
    </div>
  </div>`;
}

// "26, tekoca" (zapis skripte backtest_napovedi.py) -> "sezoni 2025/26 in 2026/27".
// Skripta zapise polje `sezone`; stran je brala `sezona` in pisala "undefined".
function _oznakaSezon(v){
  const ime=id=>`${id+1999}/${String(id+2000).slice(-2)}`;
  const sez=String(v||'').split(',').map(x=>x.trim()).filter(Boolean)
    .map(x=>/^\d+$/.test(x)?ime(parseInt(x,10)):ime(SEASON_ID));
  const enotne=[...new Set(sez)];
  if(!enotne.length)return 'vse sezone';
  if(enotne.length===1)return 'sezona '+enotne[0];
  return (enotne.length===2?'sezoni ':'sezone ')+enotne.slice(0,-1).join(', ')+' in '+enotne[enotne.length-1];
}
function renderNapovedi(){
  const wrap=document.getElementById('napovedi-wrap');
  if(!wrap)return;
  if(!allMatches.length){wrap.innerHTML='<div class="empty">Naloži podatke</div>';return;}

  const now=new Date();
  const upcoming=allMatches.filter(m=>m.status!=='FINISHED'&&m.status!=='LIVE'&&m.firstTeamName&&m.secondTeamName&&new Date(m.dateTime)>now)
    .sort((a,b)=>new Date(a.dateTime)-new Date(b.dateTime));

  let html=`
    <div style="font-size:.82rem;color:var(--sub);font-family:var(--fm);margin-bottom:18px;line-height:1.5">
      Verjetnost zmage za prihajajoče tekme. Model združuje <strong>ekipni ELO</strong> (kdo je zmagoval) in <strong>bElo moč postave</strong> (kakovost igralcev), upošteva pa tudi prednost domačega igrišča. Ni stava — le statistična ocena.
    </div>
    <div id="nap-tocnost"></div>`;
  // Koliko je model vreden — izmerjeno na odigrani sezoni. Doslej je stran
  // napovedovala, nikoli pa ni povedala, ali se je izslo.
  nalozoTocnost();

  if(!upcoming.length){
    // Pokaži zadnje 3 odigrane kot kontekst (poletni premor / med fazami)
    const recent=allMatches.filter(m=>m.status==='FINISHED').sort((a,b)=>new Date(b.dateTime)-new Date(a.dateTime)).slice(0,3);
    let rec='';
    if(recent.length){
      rec='<div style="font-family:var(--fm);font-size:.7rem;letter-spacing:.08em;color:var(--mut);text-transform:uppercase;margin:24px 0 10px">Zadnje odigrane</div><div style="display:flex;flex-direction:column;gap:8px">';
      recent.forEach(m=>{
        const n1=normalizeTeamName(m.firstTeamName),n2=normalizeTeamName(m.secondTeamName);
        const w1=m.firstTeamScore>m.secondTeamScore;
        rec+=`<div style="background:var(--card);border:1px solid var(--border);border-radius:12px;padding:12px 16px;display:flex;flex-direction:row;align-items:center;gap:10px;cursor:pointer" onclick="openMatch('${m.id}')">
          ${teamLogoHtml(n1,24)}<span style="font-family:var(--fh);font-weight:${w1?700:500};flex:1;min-width:0">${TEAM_SHORT[n1]||m.firstTeamName}</span>
          <span style="font-family:var(--fh);font-weight:800;white-space:nowrap"><span style="color:${w1?'var(--text)':'var(--mut)'}">${m.firstTeamScore}</span> : <span style="color:${!w1?'var(--text)':'var(--mut)'}">${m.secondTeamScore}</span></span>
          <span style="font-family:var(--fh);font-weight:${!w1?700:500};flex:1;min-width:0;text-align:right">${TEAM_SHORT[n2]||m.secondTeamName}</span>${teamLogoHtml(n2,24)}
        </div>`;
      });
      rec+='</div>';
    }
    wrap.innerHTML=html+`<div style="text-align:center;padding:36px 20px 8px"><div style="font-size:2.4rem;margin-bottom:10px">🏖️</div><div style="font-family:var(--fh);font-weight:700;font-size:1rem;margin-bottom:6px">Trenutno ni razporejenih tekem</div><div style="font-size:.8rem;color:var(--mut);font-family:var(--fm)">Napovedi se prikažejo, ko KZS objavi razpored naslednjega kroga.</div></div>`+rec;
    return;
  }

  // Grupiraj po datumu
  const byDate={};
  upcoming.slice(0,30).forEach(m=>{
    const d=new Date(m.dateTime);
    const key=d.toLocaleDateString('sl',{weekday:'long',day:'numeric',month:'long'});
    (byDate[key]=byDate[key]||[]).push(m);
  });

  Object.entries(byDate).forEach(([date,matches])=>{
    html+=`<div style="font-family:var(--fm);font-size:.7rem;letter-spacing:.08em;color:var(--mut);text-transform:uppercase;margin:20px 0 10px">${date}</div>`;
    html+='<div style="display:flex;flex-direction:column;gap:10px">';
    matches.forEach(m=>{
      const t1=m.firstTeamName,t2=m.secondTeamName;
      const c1=TEAM_COLORS[normalizeTeamName(t1)]||'#f97316';
      const c2=TEAM_COLORS[normalizeTeamName(t2)]||'#3b82f6';
      const pr=predictWinProb(t1,t2);
      const fav=pr.p1>=pr.p2;
      const time=uraTekme(m.dateTime);
      const conf=Math.abs(pr.p1-50); // 0=izenačeno, 50=zanesljivo
      const confLbl=conf<8?'Izenačeno':conf<20?'Rahla prednost':conf<33?'Jasen favorit':'Velik favorit';
      html+=`<div class="napoved-card" style="background:var(--card);border:1px solid var(--border);border-radius:14px;padding:16px 18px;cursor:pointer" onclick="openMatch('${m.id}')">
        <div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:12px">
          <div style="display:flex;align-items:center;gap:10px;flex:1;min-width:0">
            ${teamLogoHtml(t1,30)}
            <span style="font-family:var(--fh);font-weight:${fav?700:600};font-size:.92rem;color:${fav?'var(--text)':'var(--sub)'}">${TEAM_SHORT[normalizeTeamName(t1)]||t1}</span>
          </div>
          <div style="text-align:center;padding:0 12px">
            <div style="font-family:var(--fm);font-size:.6875rem;color:var(--mut)">${time}</div>
            <div style="font-family:var(--fh);font-weight:700;color:var(--mut);font-size:.8rem">VS</div>
          </div>
          <div style="display:flex;align-items:center;gap:10px;flex:1;min-width:0;justify-content:flex-end">
            <span style="font-family:var(--fh);font-weight:${!fav?700:600};font-size:.92rem;color:${!fav?'var(--text)':'var(--sub)'};text-align:right">${TEAM_SHORT[normalizeTeamName(t2)]||t2}</span>
            ${teamLogoHtml(t2,30)}
          </div>
        </div>
        <div style="display:flex;align-items:center;gap:10px">
          <span style="font-family:var(--fs);font-weight:800;font-size:1.15rem;color:${c1};min-width:46px">${pr.p1}%</span>
          <div style="flex:1;height:8px;border-radius:4px;overflow:hidden;display:flex;background:rgba(255,255,255,.05)">
            <div style="height:100%;width:${pr.p1}%;background:${pr.p1>=pr.p2?'var(--acc)':'var(--sub)'}"></div>
            <div style="height:100%;width:${pr.p2}%;background:${pr.p2>pr.p1?'var(--acc)':'var(--border2)'}"></div>
          </div>
          <span style="font-family:var(--fs);font-weight:800;font-size:1.15rem;color:${c2};min-width:46px;text-align:right">${pr.p2}%</span>
        </div>
        <div style="display:flex;align-items:center;justify-content:center;gap:8px;margin-top:8px">
          <span style="font-size:.6875rem;color:var(--mut);font-family:var(--fm)">${confLbl}</span>
          ${pr.blended?'<span style="font-size:.6875rem;color:#a855f7;font-family:var(--fm);border:1px solid #a855f733;border-radius:4px;padding:1px 6px">ELO + bElo</span>':'<span style="font-size:.6875rem;color:var(--mut);font-family:var(--fm);border:1px solid var(--border);border-radius:4px;padding:1px 6px">ELO</span>'}
        </div>
      </div>`;
    });
    html+='</div>';
  });

  wrap.innerHTML=html;
}

function renderMatchPreview(matchInfo){return Court.preview(matchInfo)}


// ═══════════════════════════════════════════════════
// MVP TRACKER
// ═══════════════════════════════════════════════════
// ═══ MVP ═══
// Ocena = Game Score na tekmo (John Hollinger) x uspeh ekipe na njegovih tekmah.
// Prej: tocke + 0,7 skoka + 0,8 podaje + ... + 0,3 x EFE. EFE ze vsebuje tocke,
// skoke, podaje, ukradene, blokade in izgube — vse se je stelo dvakrat; zgresene
// mete je formula kaznovala le posredno (0,3 x EFE), zmag ekipe pa sploh ne.
//   Game Score = PTS + 0,4 FG - 0,7 FGA - 0,4 (FTA-FT) + 0,7 OR + 0,3 DR
//                + STL + 0,7 AST + 0,7 BLK - 0,4 PF - TOV
//   Uspeh ekipe = 0,8 + 0,4 x delez zmag na tekmah, ki jih je IGRAL (0,8 - 1,2)
// Ista formula je v scripts/fetch_data.py (mvp_score) za hitri Pregled.
function gameScore(x){
  return x.pts+0.4*x.fgm-0.7*x.fga-0.4*(x.fta-x.ftm)+0.7*x.orb+0.3*x.drb
    +x.stl+0.7*x.ast+0.7*x.blk-0.4*x.pf-x.tov;
}
var _mvpTekme=null;
function _zmagaEkipe(matchId,team){
  if(!_mvpTekme||_mvpTekme.src!==allMatches)_mvpTekme={src:allMatches,m:new Map(allMatches.map(m=>[m.id,m]))};
  const m=_mvpTekme.m.get(matchId);
  if(!m||m.status!=='FINISHED')return null;
  if(m.firstTeamName===team)return m.firstTeamScore>m.secondTeamScore;
  if(m.secondTeamName===team)return m.secondTeamScore>m.firstTeamScore;
  return null;
}
function mvpUspehEkipe(p){
  let w=0,n=0;
  (playerGameLog[p[F.pid]]||[]).forEach(g=>{const z=_zmagaEkipe(g.matchId,g.team);if(z!==null){n++;if(z)w++;}});
  return n?0.8+0.4*(w/n):1;
}
function calcMvpScore(p){
  const t=Math.max(p[F.T],1);
  const gs=gameScore({pts:p[F.toc],fgm:p[F.fg2m]+p[F.fg3m],fga:p[F.fg2a]+p[F.fg3a],ftm:p[F.ftm],fta:p[F.fta],
    orb:p[F.nap],drb:p[F.obr],stl:p[F.sto],ast:p[F.pod],blk:p[F.blk],pf:p[F.pz],tov:p[F.izg]})/t;
  return gs*mvpUspehEkipe(p);
}

function getMvpByRound(round,n=3){
  const roundMatchIds=new Set(allMatches.filter(m=>m.round===round&&m.status==='FINISHED').map(m=>m.id));
  if(!roundMatchIds.size)return null;
  const scores=[];
  P.forEach((p,pi)=>{
    const log=playerGameLog[p[F.pid]];
    if(!log)return;
    const game=log.find(g=>roundMatchIds.has(g.matchId));
    if(!game)return;
    // Prej se je bralo game.stl/blk/tov, ki jih dnevnik ni imel — MVP kola ni
    // poznal ukradenih zog, blokad in izgub. Zmaga doda 10 %.
    const g0=k=>game[k]||0;
    const gs=gameScore({pts:g0('pts'),fgm:g0('fgm'),fga:g0('fga'),ftm:g0('ftm'),fta:g0('fta'),orb:g0('orb'),
      drb:g0('drb'),stl:g0('stl'),ast:g0('ast'),blk:g0('blk'),pf:g0('pf'),tov:g0('tov')});
    const s=gs*(_zmagaEkipe(game.matchId,game.team)?1.1:1);
    scores.push({p,pi,s,game});
  });
  // igralec z vec vrsticami (prestop med sezono) bi se sicer pojavil dvakrat
  const videni=new Set();
  return scores.sort((a,b)=>b.s-a.s).filter(x=>!videni.has(x.p[F.pid])&&videni.add(x.p[F.pid])).slice(0,n);
}

function mvpCard(player,score,label,color,rank){
  if(!player)return '';
  const pi=P.indexOf(player);
  const t=Math.max(player[F.T],1);
  const tc=TEAM_COLORS[player[F.team]]||'#888';
  // Smer A: brez medalj in mavricnih stevilk; ekipa kot pika, rang stevilka.
  // Gumb "Deli" je bil desno zgoraj — cez MVP oceno; zdaj desno spodaj.
  const stats=[
    {v:(player[F.toc]/t).toFixed(1),l:'točk'},
    {v:((player[F.nap]+player[F.obr])/t).toFixed(1),l:'skokov'},
    {v:(player[F.pod]/t).toFixed(1),l:'podaj'},
    {v:(player[F.efe]/t).toFixed(1),l:'EFE'},
    {v:player[F.T],l:'tekem'}
  ].map(x=>`<div><div class="mvpk-v">${x.v}</div><div class="mvpk-l">${x.l}</div></div>`).join('');
  return `<div class="mvpk" onclick="showPlayer(${pi})">
    <div class="mvpk-top">
      <div style="min-width:0">
        <div class="mvpk-lbl"><span class="rang${rank===0?' prvi':''}">${rank+1}</span>${String(label).replace(/^\p{Extended_Pictographic}️?\s*/u,'')}</div>
        <div class="mvpk-ime">${player[F.name]}</div>
        <div class="mvpk-ek"><i class="ek-pika" style="background:${tc}"></i>${player[F.team]}</div>
      </div>
      <div style="text-align:right;flex-shrink:0">
        <div class="mvpk-ocena" data-count="${score.toFixed(1)}" data-dec="1">0</div>
        <div class="mvpk-l">MVP ocena</div>
      </div>
    </div>
    <div class="mvpk-st">${stats}</div>
    <div class="mvpk-deli" onclick="event.stopPropagation();openShareCard(${pi})" title="Deli kartico">
      <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M4 12v8a2 2 0 002 2h12a2 2 0 002-2v-8M16 6l-4-4-4 4M12 2v14"/></svg>
    </div>
  </div>`;
}

function renderMVP(){
  const wrap=document.getElementById('mvp-wrap');
  if(!wrap||!P.length)return;

  const {maxRd,minGames,ranked}=SKL.race();
  const LP=getLeaguePlayers();

  // MVP Končnice
  const pfPhases=['Četrtfinale','Polfinale','Finale','Osmina finala'];
  const pfPlayers=LP.filter(p=>{
    const log=playerGameLog[p[F.pid]];
    if(!log)return false;
    return log.filter(g=>{const m=allMatches.find(x=>x.id===g.matchId);return pfPhases.includes(m?.competitions?.[0]?.competitionPhaseName||'');}).length>=2;
  });
  const pfRanked=pfPlayers.map(p=>{
    const log=playerGameLog[p[F.pid]]||[];
    const pfGs=log.filter(g=>{const m=allMatches.find(x=>x.id===g.matchId);return pfPhases.includes(m?.competitions?.[0]?.competitionPhaseName||'');});
    if(!pfGs.length)return null;
    const avgPts=pfGs.reduce((s,g)=>s+g.pts,0)/pfGs.length;
    const avgReb=pfGs.reduce((s,g)=>s+g.reb,0)/pfGs.length;
    const avgAst=pfGs.reduce((s,g)=>s+g.ast,0)/pfGs.length;
    const avgEfe=pfGs.reduce((s,g)=>s+g.efe,0)/pfGs.length;
    return{p,score:avgPts*1.0+avgReb*0.7+avgAst*0.8+avgEfe*0.3};
  }).filter(Boolean).sort((a,b)=>b.score-a.score);

  // MVP po krogih (zadnjih 5)
  const roundMvps=[];
  for(let r=maxRd;r>=Math.max(1,maxRd-4);r--){
    const top=getMvpByRound(r);
    if(top&&top.length)roundMvps.push({round:r,top});
  }

  const mvpSezonaHtml=ranked.slice(0,3).map(({p,score},i)=>mvpCard(p,score,'MVP sezone','#fbbf24',i)).join('');
  const pfMvpHtml=pfRanked.slice(0,3).map(({p,score},i)=>mvpCard(p,score,'MVP končnice','#a855f7',i)).join('');

  const roundHtml=roundMvps.map(({round,top})=>{
    const best=top[0];
    const tc=TEAM_COLORS[best.p[F.team]]||'#888';
    return '<div class="mvpk" onclick="showPlayer('+best.pi+')">'
      +'<div class="mvpk-lbl">MVP '+round+'. kroga</div>'
      +'<div style="display:flex;align-items:center;gap:12px">'
      +'<div style="flex:1;min-width:0"><div class="mvpk-ime" style="font-size:1.15rem">'+best.p[F.name]+'</div>'
      +'<div class="mvpk-ek"><i class="ek-pika" style="background:'+tc+'"></i>'+(TEAM_SHORT[best.p[F.team]]||best.p[F.team])+'</div></div>'
      +'<div class="mvpk-st" style="padding:0;gap:12px">'
      +'<div><div class="mvpk-v">'+best.game.pts+'</div><div class="mvpk-l">točk</div></div>'
      +'<div><div class="mvpk-v">'+best.game.reb+'</div><div class="mvpk-l">skokov</div></div>'
      +'<div><div class="mvpk-v">'+best.game.ast+'</div><div class="mvpk-l">podaj</div></div>'
      +'<div><div class="mvpk-v">'+best.game.efe.toFixed(0)+'</div><div class="mvpk-l">EFE</div></div>'
      +'</div></div></div>';
  }).join('');

  const leaderboard='<div style="overflow-x:auto;border-radius:12px;border:1px solid var(--border)"><table class="standings-table"><thead><tr>'
    +'<th>M</th><th>IGRALEC</th><th>EKIPA</th><th>T</th>'
    +'<th>TOČ</th><th>SK</th><th>POD</th><th>EFE</th><th>MVP</th>'
    +'</tr></thead><tbody>'
    +ranked.slice(0,10).map(({p,score},i)=>{
      const t=Math.max(p[F.T],1),tc=TEAM_COLORS[p[F.team]]||'#888';
      const medals=['🥇','🥈','🥉'];
      const ph=playerPhotoUrl(p[F.pid]);
      const ini=p[F.name].split(' ').map(w=>w[0]).join('').slice(0,2);
      const av=ph?'<img src="'+ph+'" class="rec-avatar" style="width:28px;height:32px" onerror="this.outerHTML=\'<span class=&quot;rec-avatar-fb&quot; style=&quot;width:28px;height:32px;background:'+tc+'33;color:'+tc+'&quot;>'+ini+'</span>\'">':'<span class="rec-avatar-fb" style="width:28px;height:32px;background:'+tc+'33;color:'+tc+'">'+ini+'</span>';
      return '<tr onclick="showPlayer('+P.indexOf(p)+')" style="cursor:pointer">'
        +'<td><span class="rang'+(i===0?' prvi':'')+'">'+(i+1)+'</span></td>'
        +'<td><div style="display:flex;align-items:center;gap:8px">'+av+'<span style="font-weight:600">'+p[F.name]+'</span></div></td>'
        +'<td style="color:var(--sub);font-size:.75rem"><div style="display:flex;align-items:center;gap:6px">'+teamLogoHtml(p[F.team],20)+(TEAM_SHORT[p[F.team]]||p[F.team])+'</div></td>'
        +'<td>'+p[F.T]+'</td>'
        +'<td style="font-weight:600">'+(p[F.toc]/t).toFixed(1)+'</td>'
        +'<td>'+((p[F.nap]+p[F.obr])/t).toFixed(1)+'</td>'
        +'<td>'+(p[F.pod]/t).toFixed(1)+'</td>'
        +'<td>'+(p[F.efe]/t).toFixed(1)+'</td>'
        +'<td style="font-family:var(--fd);font-weight:700;font-size:1.05rem">'+score.toFixed(1)+'</td>'
        +'</tr>';
    }).join('')+'</tbody></table></div>';

  // Big MVP spotlight for the #1 player
  let mvpHero='';
  if(ranked.length){
    const {p,score}=ranked[0];
    const t=Math.max(p[F.T],1);
    const tc=TEAM_COLORS[(p[F.team]||'').split(' / ')[0]]||'#fbbf24';
    const grad=`linear-gradient(135deg,${tc},${_shade(tc,-48)})`;
    const pIdx=P.findIndex(x=>x[F.pid]===p[F.pid]);
    const totalSk=p[F.nap]+p[F.obr];
    mvpHero=`<div class="mvp-hero" style="--mvph-grad:${grad}" onclick="showPlayer(${pIdx})">
      <div class="mvp-hero-glow"></div>
      <div class="mvp-hero-badge">Vodilni kandidat za MVP</div>
      <div class="mvp-hero-body">
        <div style="display:flex;align-items:center;gap:16px">
          ${(()=>{const ph=playerPhotoUrl(p[F.pid]);const ini=p[F.name].split(' ').map(x=>x[0]).join('').slice(0,2);
            return `<div class="pp-photo-wrap" style="width:72px;height:72px">${ph?`<img src="${ph}" class="pp-photo" style="width:72px;height:72px" onerror="this.parentElement.querySelector('.pp-photo-logo')?.remove();_ppPhotoErr(this,'${ini}',72)">`:`<div class="pp-photo-fallback" style="width:72px;height:72px">${ini}</div>`}<span class="pp-photo-logo">${teamLogoHtml(p[F.team],24)}</span></div>`;})()}
          <div>
            <div class="mvp-hero-name">${p[F.name]}</div>
            <div class="mvp-hero-team">${p[F.team]} · ${nTekem(p[F.T])}</div>
          </div>
        </div>
        <div class="mvp-hero-stats">
          <div class="mvp-hs"><div class="v">${score.toFixed(1)}</div><div class="l">MVP ocena</div></div>
          <div class="mvp-hs"><div class="v">${(p[F.toc]/t).toFixed(1)}</div><div class="l">Točk</div></div>
          <div class="mvp-hs"><div class="v">${(totalSk/t).toFixed(1)}</div><div class="l">Skokov</div></div>
          <div class="mvp-hs"><div class="v">${(p[F.pod]/t).toFixed(1)}</div><div class="l">Asist.</div></div>
        </div>
      </div>
    </div>`;
  }
  wrap.innerHTML=
    mvpHero
    +'<div class="sec-head" style="--sh-c:#fbbf24">Najožji krog za MVP sezone</div>'
    +'<div style="display:grid;grid-template-columns:repeat(auto-fill,minmax(min(300px,100%),1fr));gap:12px;margin-bottom:24px">'+mvpSezonaHtml+'</div>'
    +(pfMvpHtml?'<div class="sec-head" style="--sh-c:#a855f7">MVP končnice</div><div style="display:grid;grid-template-columns:repeat(auto-fill,minmax(min(300px,100%),1fr));gap:12px;margin-bottom:24px">'+pfMvpHtml+'</div>':'')
    +'<div class="sec-head vrsta-h">MVP po krogih<button class="peterka-btn" onclick="openRoundCard(\'rd\')">Peterka kola →</button></div>'
    +'<div style="display:grid;grid-template-columns:repeat(auto-fill,minmax(260px,1fr));gap:10px;margin-bottom:24px">'+(roundHtml||'<div class="empty">Ni podatkov po krogih</div>')+'</div>'
    +'<div class="sec-head">Top 10</div>'
    +leaderboard
    +'<div style="font-size:.6875rem;color:var(--mut);margin-top:10px;font-family:var(--fm)">MVP ocena = Game Score na tekmo (točke, podaje, skoki, ukradene, blokade − zgrešeni meti, izgube, osebne) × uspeh ekipe na njegovih tekmah (0,8–1,2) · najmanj '+nTekem(minGames)+' · '+maxRd+'. krog</div>';
  requestAnimationFrame(()=>{activateCounters(wrap);staggerReveal(wrap,'.hcard, [onclick^="showPlayer"]');});
}

// ═══════════════════════════════════════════════════
// RACE CHART
// ═══════════════════════════════════════════════════
let raceRound = 0;
let raceMaxRound = 0;
let raceData = {};

function buildRaceData() {
  const rdMatches = allMatches
    .filter(m => m.status === 'FINISHED' &&
      m.competitions?.[0]?.competitionPhaseName === 'Redni del')
    .sort((a,b) => new Date(a.dateTime) - new Date(b.dateTime));

  raceMaxRound = Math.max(...rdMatches.map(m => m.round), 0);
  raceData = {};

  for(let r = 1; r <= raceMaxRound; r++) {
    const roundMatches = rdMatches.filter(m => m.round <= r);
    const standings = {};
    roundMatches.forEach(m => {
      const t1=m.firstTeamName, t2=m.secondTeamName;
      if(!standings[t1])standings[t1]={name:t1,W:0,L:0,ptsFor:0,ptsAga:0};
      if(!standings[t2])standings[t2]={name:t2,W:0,L:0,ptsFor:0,ptsAga:0};
      standings[t1].ptsFor+=m.firstTeamScore; standings[t1].ptsAga+=m.secondTeamScore;
      standings[t2].ptsFor+=m.secondTeamScore; standings[t2].ptsAga+=m.firstTeamScore;
      if(m.firstTeamScore>m.secondTeamScore){standings[t1].W++;standings[t2].L++;}
      else{standings[t2].W++;standings[t1].L++;}
    });
    // Isti kriteriji kot na Lestvici; zadnji krog se mora ujemati z njo.
    // Prej samo po tockah: izenacene ekipe so ostale v nakljucnem vrstnem redu
    // (Krka pred Sencurjem pri +49 : +57).
    const sorted = applyFibaTiebreakers(Object.values(standings), allMatches, r===raceMaxRound?'Redni del':null).map(st=>[st.name,st]);
    sorted.forEach(([name,st],pos)=>{
      if(!raceData[name])raceData[name]=[];
      raceData[name].push({round:r,pos:pos+1,pts:st.W*2+st.L});
    });
  }
}

function drawRaceChart(){
  const wrap=document.getElementById('race-wrap');
  if(!wrap||!Object.keys(raceData).length){
    if(wrap)wrap.innerHTML='<div class="empty" style="padding:40px 0;text-align:center">Ni podatkov</div>';
    return;
  }

  const teams=Object.keys(raceData);
  const nTeams=teams.length;
  const currentRound=Math.min(raceRound||raceMaxRound,raceMaxRound);
  const slider=document.getElementById('race-slider');
  const lbl=document.getElementById('race-round-lbl');
  if(slider){slider.max=raceMaxRound;slider.value=currentRound;}
  if(lbl)lbl.textContent='K'+currentRound;

  const W=wrap.offsetWidth||800;
  const H=Math.max(360,nTeams*34+60);
  const PAD={l:28,r:100,t:18,b:26};
  const chartW=W-PAD.l-PAD.r;
  const chartH=H-PAD.t-PAD.b;

  const xR=r=>PAD.l+(r-1)/(Math.max(raceMaxRound-1,1))*chartW;
  const yP=p=>PAD.t+(p-1)/(Math.max(nTeams-1,1))*chartH;

  let svg='';

  // Grid
  for(let r=1;r<=raceMaxRound;r++){
    if(r===1||r%5===0||r===raceMaxRound){
      const x=xR(r);
      const isNow=r===currentRound;
      svg+=`<line x1="${x}" y1="${PAD.t}" x2="${x}" y2="${PAD.t+chartH}"
        stroke="${isNow?'rgba(249,115,22,.25)':'rgba(255,255,255,.04)'}"
        stroke-width="${isNow?1.5:1}"/>`;
      svg+=`<text x="${x}" y="${H-6}" text-anchor="middle"
        fill="${isNow?'rgba(249,115,22,.7)':'rgba(255,255,255,.2)'}"
        font-size="10" font-family="Inter,sans-serif"
        font-weight="${isNow?700:400}">K${r}</text>`;
    }
  }

  // Position labels
  for(let p=1;p<=Math.min(nTeams,10);p++){
    svg+=`<text x="${PAD.l-6}" y="${yP(p)+4}" text-anchor="end"
      fill="rgba(255,255,255,.18)" font-size="10"
      font-family="Inter,sans-serif">${p}</text>`;
  }

  // Full lines (all rounds) + moving dot
  teams.forEach(team=>{
    const data=raceData[team]||[];
    if(!data.length)return;
    const color=TEAM_COLORS[team]||'#888';

    // Full line always
    const pts=data.map(d=>`${xR(d.round).toFixed(1)},${yP(d.pos).toFixed(1)}`).join(' ');
    svg+=`<polyline points="${pts}" fill="none" stroke="${color}"
      stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"
      opacity="0.35"/>`;

    // Bold segment up to currentRound
    const activePts=data.filter(d=>d.round<=currentRound)
      .map(d=>`${xR(d.round).toFixed(1)},${yP(d.pos).toFixed(1)}`).join(' ');
    if(activePts){
      svg+=`<polyline points="${activePts}" fill="none" stroke="${color}"
        stroke-width="3" stroke-linecap="round" stroke-linejoin="round"
        opacity="0.95" style="filter:drop-shadow(0 0 3px ${color}66)"/>`;
    }

    // Moving dot + logo at currentRound
    const cur=data.find(d=>d.round===currentRound)||data.filter(d=>d.round<=currentRound).slice(-1)[0];
    if(cur){
      const cx=xR(cur.round),cy=yP(cur.pos);
      svg+=`<circle cx="${cx}" cy="${cy}" r="11" fill="${color}" opacity="0.18"/>`;
      svg+=`<circle cx="${cx}" cy="${cy}" r="5" fill="${color}" style="filter:drop-shadow(0 0 4px ${color})"/>`;
      // Logo if available, else short name
      const lu=teamLogoUrl(team);
      if(lu){
        svg+=`<image href="${lu}" x="${cx+10}" y="${cy-11}" width="22" height="22" style="filter:drop-shadow(0 1px 2px rgba(0,0,0,.4))"/>`;
        svg+=`<text x="${cx+36}" y="${cy+4}" fill="${color}" font-size="11" font-family="Inter,sans-serif" font-weight="700">${TEAM_SHORT[team]||team.split(' ').slice(-1)[0]}</text>`;
      } else {
        svg+=`<text x="${cx+12}" y="${cy+4}" fill="${color}" font-size="11" font-family="Inter,sans-serif" font-weight="700">${TEAM_SHORT[team]||team.split(' ').slice(-1)[0]}</text>`;
      }
    } else {
      // End label
      const last=data[data.length-1];
      svg+=`<text x="${xR(last.round)+10}" y="${yP(last.pos)+4}" fill="${color}"
        font-size="11" font-family="Inter,sans-serif"
        font-weight="600" opacity="0.5">${TEAM_SHORT[team]||team.split(' ').slice(-1)[0]}</text>`;
    }
  });

  wrap.innerHTML=`<svg viewBox="0 0 ${W} ${H}" style="width:100%;display:block">${svg}</svg>`;
}

function drawRaceStandings(){
  const wrap=document.getElementById('race-standings');
  if(!wrap||!Object.keys(raceData).length)return;
  const currentRound=Math.min(raceRound||raceMaxRound,raceMaxRound);
  const standings=[];
  Object.entries(raceData).forEach(([team,data])=>{
    const d=data.find(x=>x.round===currentRound);
    if(d)standings.push({team,pos:d.pos,pts:d.pts});
  });
  standings.sort((a,b)=>a.pos-b.pos);
  const N=standings.length;
  const clCount=currentLeague==='liga1'?7:(N>=10?8:N>=8?6:Math.ceil(N/2));
  const rows=standings.map((s,i)=>{
    const tc=TEAM_COLORS[s.team]||'#888';
    const rdMs=allMatches.filter(m=>m.status==='FINISHED'&&m.round<=currentRound&&
      m.competitions?.[0]?.competitionPhaseName==='Redni del'&&
      (m.firstTeamName===s.team||m.secondTeamName===s.team));
    const W=rdMs.filter(m=>(m.firstTeamName===s.team&&m.firstTeamScore>m.secondTeamScore)||(m.secondTeamName===s.team&&m.secondTeamScore>m.firstTeamScore)).length;
    const posCls=i===0?'p1':i===1?'p2':i===2?'p3':'pn';
    const zone=i<clCount?'zone-cl':'';
    // Position movement vs previous round
    let move='';
    const prev=raceData[s.team]?.find(x=>x.round===currentRound-1);
    if(prev){
      const delta=prev.pos-s.pos;
      if(delta>0)move=`<span style="color:#22c55e;font-size:.7rem">▲${delta}</span>`;
      else if(delta<0)move=`<span style="color:#ef4444;font-size:.7rem">▼${-delta}</span>`;
      else move=`<span style="color:var(--mut);font-size:.7rem">–</span>`;
    }
    return `<tr>
      <td><span class="std-pos ${posCls} ${zone}">${s.pos}</span></td>
      <td><div class="std-team-cell"><span class="std-team-bar" style="background:${tc}"></span>${teamLogoHtml(s.team,24)}<span class="std-team-name team-clickable" onclick="showTeamProfile('${s.team.replace(/'/g,"\\'")}')">${s.team}</span></div></td>
      <td>${move}</td>
      <td>${rdMs.length}</td>
      <td style="color:#22c55e;font-weight:700">${W}</td>
      <td style="color:#ef4444">${rdMs.length-W}</td>
      <td style="font-weight:800;color:var(--acc);font-size:.95rem">${s.pts}</td></tr>`;
  }).join('');
  const oldRows=Court.positions(wrap);
  wrap.innerHTML=`<div class="sec-head" style="--sh-c:var(--acc);margin:0 0 12px">Lestvica — krog ${currentRound}</div>
    <div style="overflow-x:auto;border-radius:14px;border:1px solid var(--border)"><table class="standings-table"><thead><tr>
      <th>M</th><th style="text-align:left;padding-left:30px">EKIPA</th><th></th><th>T</th><th>Z</th><th>P</th><th>TČ</th>
    </tr></thead><tbody>${rows}</tbody></table></div>`;
  Court.move(wrap,oldRows);
}

// ═══ RACE PLAYBACK ═══
_racePlayTimer=null;
function updateRaceLbl(){
  const sl=document.getElementById('race-slider');
  const lbl=document.getElementById('race-round-lbl');
  if(lbl)lbl.textContent='Krog '+(raceRound||1);
  if(sl){
    const pct=(sl.value-sl.min)/(sl.max-sl.min)*100;
    sl.style.setProperty('--race-pct',pct+'%');
  }
}
function toggleRacePlay(){
  const btn=document.getElementById('race-play');
  if(_racePlayTimer){
    clearInterval(_racePlayTimer);_racePlayTimer=null;
    if(btn){btn.textContent='▶';btn.classList.remove('playing');}
    return;
  }
  const sl=document.getElementById('race-slider');
  if(!sl)return;
  // If at end, restart
  if(parseInt(sl.value)>=parseInt(sl.max))sl.value=sl.min;
  if(btn){btn.textContent='⏸';btn.classList.add('playing');}
  _racePlayTimer=setInterval(()=>{
    let v=parseInt(sl.value);
    if(v>=parseInt(sl.max)){
      clearInterval(_racePlayTimer);_racePlayTimer=null;
      if(btn){btn.textContent='▶';btn.classList.remove('playing');}
      return;
    }
    sl.value=v+1;
    raceRound=v+1;
    drawRaceChart();drawRaceStandings();updateRaceLbl();
  },700);
}

function initRaceChart(){
  buildRaceData();
  raceRound=raceMaxRound;
  const slider=document.getElementById('race-slider');
  if(slider){slider.max=raceMaxRound;slider.value=raceMaxRound;}
  raceRound=raceMaxRound;
  updateRaceLbl();
  // Wait for tab to be visible before rendering chart
  requestAnimationFrame(()=>{
    requestAnimationFrame(()=>{
      drawRaceChart();
      drawRaceStandings();
    });
  });
}

// ═══════════════════════════════════════════════════
// CROSS LIGA PRIMERJAVA
// ═══════════════════════════════════════════════════
let _crossTab = 'obisk';

function setCrossTab(tab){
  _crossTab = tab;
  ['obisk','sodniki','starost','stats','top'].forEach(t=>{
    const btn = document.getElementById('cx-btn-'+t);
    if(btn) btn.classList.toggle('active', t===tab);
  });
  renderCrossLeague();
}

function renderCrossLeague(){
  const wrap=document.getElementById('crossliga-wrap');
  if(!wrap)return;
  const cd=window.crossLeagueData;
  if(!cd){wrap.innerHTML='<div class="empty">Podatki niso naloženi.</div>';return;}

  const {liga1:d1,liga2:d2,liga3:d3,names,colors}=cd;

  if(_crossTab==='obisk') renderCrossObisk(wrap,d1,d2,d3,names,colors);
  else if(_crossTab==='sodniki') renderCrossSodniki(wrap,d1,d2,d3,names,colors);
  else if(_crossTab==='starost') renderCrossStarost(wrap,d1,d2,d3,names,colors);
  else if(_crossTab==='stats') renderCrossStats(wrap,d1,d2,d3,names,colors);
  else if(_crossTab==='top') renderCrossTop(wrap,d1,d2,d3,names,colors);
}

function renderCrossObisk(wrap,d1,d2,d3,names,colors){
  const attByLeague=[d1,d2,d3].map((d,li)=>{
    const matches=(d.allMatches||[]).filter(m=>m.status==='FINISHED'&&m.attendance>0);
    const total=matches.reduce((s,m)=>s+m.attendance,0);
    const avg=matches.length?Math.round(total/matches.length):0;
    const max=matches.length?Math.max(...matches.map(m=>m.attendance)):0;
    const byRound={};
    matches.forEach(m=>{
      if(!byRound[m.round])byRound[m.round]={total:0,count:0};
      byRound[m.round].total+=m.attendance;byRound[m.round].count++;
    });
    return{name:names[li],color:colors[li],avg,total,max,count:matches.length,byRound,matches};
  });

  const allAttMatches=[d1,d2,d3].flatMap((d,li)=>
    (d.allMatches||[]).filter(m=>m.status==='FINISHED'&&m.attendance>0)
      .map(m=>({...m,ligaName:names[li],ligaColor:colors[li]}))
  ).sort((a,b)=>b.attendance-a.attendance).slice(0,10);

  const maxAvg=Math.max(...attByLeague.map(l=>l.avg),1);
  const attBars=attByLeague.map((l,i)=>{
    const bh=Math.round((l.avg/maxAvg)*110);
    const x=60+i*160;
    return `<rect x="${x}" y="${130-bh}" width="100" height="${bh}" fill="${l.color}" rx="6" opacity="0.85"/>
      <text x="${x+50}" y="${130-bh-8}" text-anchor="middle" fill="#ccc" font-size="13" font-weight="700">${l.avg.toLocaleString()}</text>
      <text x="${x+50}" y="148" text-anchor="middle" fill="${l.color}" font-size="11" font-weight="600">${l.name}</text>`;
  }).join('');

  const top10Html=allAttMatches.map((m,i)=>{
    const date=new Date(m.dateTime).toLocaleDateString('sl',{day:'numeric',month:'short',year:'2-digit'});
    return `<div style="display:flex;align-items:center;gap:10px;padding:8px 0;border-bottom:1px solid rgba(255,255,255,.04)">
      <span style="color:var(--mut);width:22px">${i+1}.</span>
      <div style="flex:1">
        <div style="font-size:.82rem;font-weight:600">${m.firstTeamName} vs ${m.secondTeamName}</div>
        <div style="font-size:.6875rem;color:var(--mut)">${date} · <span style="color:${m.ligaColor}">${m.ligaName}</span></div>
      </div>
      <span style="font-family:var(--fh);font-weight:700;color:${m.ligaColor}">${m.attendance.toLocaleString()}</span>
    </div>`;
  }).join('');

  // Top teams by attendance across all leagues
  const allTeamAtt={};
  [d1,d2,d3].forEach((d,li)=>{
    (d.allMatches||[]).filter(m=>m.status==='FINISHED'&&m.attendance>0).forEach(m=>{
      const t=m.firstTeamName;
      if(!allTeamAtt[t])allTeamAtt[t]={total:0,count:0,liga:names[li],color:colors[li]};
      allTeamAtt[t].total+=m.attendance;allTeamAtt[t].count++;
    });
  });
  const topTeams=Object.entries(allTeamAtt)
    .map(([t,s])=>({t,avg:Math.round(s.total/s.count),count:s.count,liga:s.liga,color:s.color}))
    .filter(s=>s.count>=3).sort((a,b)=>b.avg-a.avg).slice(0,15);
  const maxTeamAvg=topTeams[0]?.avg||1;
  const teamRows=topTeams.map((s,i)=>`
    <div style="display:flex;align-items:center;gap:10px;padding:7px 0;border-bottom:1px solid rgba(255,255,255,.04)">
      <span style="color:var(--mut);width:22px;font-size:.8rem">${i+1}.</span>
      <div style="flex:1">
        <span style="font-weight:600;color:${s.color}">${s.t}</span>
        <span style="font-size:.6875rem;color:var(--mut);margin-left:6px">${s.liga}</span>
      </div>
      <div style="width:100px;height:5px;background:rgba(255,255,255,.06);border-radius:3px;overflow:hidden">
        <div style="width:${Math.round(s.avg/maxTeamAvg*100)}%;height:100%;background:${s.color};border-radius:3px"></div>
      </div>
      <span style="font-family:var(--fh);color:${s.color};font-weight:700;min-width:44px;text-align:right">${s.avg.toLocaleString()}</span>
      <span style="font-size:.6875rem;color:var(--mut);min-width:50px">${nTekem(s.count)}</span>
    </div>`).join('');

  wrap.innerHTML=`
    <div style="display:grid;grid-template-columns:repeat(3,1fr);gap:12px;margin-bottom:20px">
      ${attByLeague.map(l=>`<div style="background:var(--card);border:1px solid var(--border);border-left:1px solid var(--border);border-radius:12px;padding:14px">
        <div style="font-size:.6875rem;color:var(--mut);margin-bottom:4px">${l.name}</div>
        <div style="font-family:var(--fh);font-size:1.8rem;font-weight:800;color:${l.color};line-height:1">${l.avg.toLocaleString()}</div>
        <div style="font-size:.6875rem;color:var(--mut);margin-top:4px">povp./tekmo · ${nTekem(l.count)}</div>
        <div style="font-size:.7rem;margin-top:4px">Rekord: <b style="color:${l.color}">${l.max.toLocaleString()}</b></div>
      </div>`).join('')}
    </div>
    <div style="display:grid;grid-template-columns:1fr 1fr;gap:16px;margin-bottom:20px">
      <div style="background:var(--card);border:1px solid var(--border);border-radius:12px;padding:16px">
        <div style="font-family:var(--fh);font-size:.72rem;color:var(--mut);margin-bottom:12px">POVPREČNI OBISK PO LIGAH</div>
        <svg viewBox="0 0 540 165" style="width:100%">${attBars}</svg>
      </div>
      <div style="background:var(--card);border:1px solid var(--border);border-radius:12px;padding:16px">
        <div style="font-family:var(--fh);font-size:.72rem;color:var(--mut);margin-bottom:10px">TOP 10 TEKEM PO OBISKU</div>
        ${top10Html}
      </div>
    </div>
    <div style="background:var(--card);border:1px solid var(--border);border-radius:12px;padding:16px">
      <div style="font-family:var(--fh);font-size:.72rem;color:var(--mut);margin-bottom:10px">TOP EKIPE PO OBISKU (vse lige)</div>
      ${teamRows}
    </div>`;
}

function renderCrossSodniki(wrap,d1,d2,d3,names,colors){
  const refByLeague={};
  [d1,d2,d3].forEach((d,li)=>{
    (d.allMatches||[]).filter(m=>m.status==='FINISHED'&&m.referee1).forEach(m=>{
      [m.referee1,m.referee2,m.referee3].filter(Boolean).forEach(ref=>{
        const name=ref.person.firstName+' '+ref.person.lastName;
        if(!refByLeague[name])refByLeague[name]={name,leagues:{}};
        if(!refByLeague[name].leagues[li])refByLeague[name].leagues[li]={games:0,homeWins:0};
        refByLeague[name].leagues[li].games++;
        if(m.firstTeamScore>m.secondTeamScore)refByLeague[name].leagues[li].homeWins++;
      });
    });
  });

  const allRefs=Object.values(refByLeague).sort((a,b)=>{
    const ta=Object.values(a.leagues).reduce((s,l)=>s+l.games,0);
    const tb=Object.values(b.leagues).reduce((s,l)=>s+l.games,0);
    return tb-ta;
  });
  const multiRefs=allRefs.filter(r=>Object.keys(r.leagues).length>=2);
  const singleRefs=allRefs.filter(r=>Object.keys(r.leagues).length===1);

  const refRows=allRefs.slice(0,30).map(r=>{
    const totalGames=Object.values(r.leagues).reduce((s,l)=>s+l.games,0);
    const ligaCells=[0,1,2].map(li=>{
      const l=r.leagues[li];
      if(!l)return '<td style="text-align:center;color:rgba(255,255,255,.15)">—</td><td style="text-align:center;color:rgba(255,255,255,.15)">—</td>';
      const homePct=Math.round(l.homeWins/l.games*100);
      const hc=homePct>60?'#22c55e':homePct<40?'#60a5fa':'var(--text)';
      return `<td style="text-align:center;color:${colors[li]};font-weight:600">${l.games}</td>
        <td style="text-align:center;color:${hc};font-weight:600">${homePct}%</td>`;
    }).join('');
    const isMulti=Object.keys(r.leagues).length>=2;
    return `<tr style="${isMulti?'background:rgba(251,191,36,.04)':''}">
      <td style="font-weight:${isMulti?700:400}">${r.name}${isMulti?' <span style="font-size:.6875rem;color:#fbbf24">multi</span>':''}</td>
      <td style="text-align:center;color:var(--mut)">${totalGames}</td>
      ${ligaCells}
    </tr>`;
  }).join('');

  wrap.innerHTML=`
    <div style="display:grid;grid-template-columns:repeat(3,1fr);gap:12px;margin-bottom:20px">
      ${[0,1,2].map(li=>`<div style="background:var(--card);border:1px solid var(--border);border-left:1px solid var(--border);border-radius:12px;padding:14px">
        <div style="font-size:.6875rem;color:var(--mut);margin-bottom:4px">${names[li]}</div>
        <div style="font-family:var(--fh);font-size:1.8rem;font-weight:800;color:${colors[li]}">${allRefs.filter(r=>r.leagues[li]).length}</div>
        <div style="font-size:.6875rem;color:var(--mut)">sodnikov</div>
      </div>`).join('')}
      <div style="background:var(--card);border:1px solid var(--border);border-left:1px solid var(--border);border-radius:12px;padding:14px">
        <div style="font-size:.6875rem;color:var(--mut);margin-bottom:4px">V VEČ LIGAH</div>
        <div style="font-family:var(--fh);font-size:1.8rem;font-weight:800;color:#fbbf24">${multiRefs.length}</div>
        <div style="font-size:.6875rem;color:var(--mut)">sodnikov</div>
      </div>
    </div>
    <div style="overflow-x:auto;border-radius:12px;border:1px solid var(--border)">
      <table class="standings-table">
        <thead><tr>
          <th style="text-align:left">SODNIK</th>
          <th style="text-align:center">SKUPAJ</th>
          <th style="text-align:center;color:${colors[0]}">1.SKL</th><th style="text-align:center;color:${colors[0]}">DOM%</th>
          <th style="text-align:center;color:${colors[1]}">2.SKL</th><th style="text-align:center;color:${colors[1]}">DOM%</th>
          <th style="text-align:center;color:${colors[2]}">3.SKL</th><th style="text-align:center;color:${colors[2]}">DOM%</th>
        </tr></thead>
        <tbody>${refRows}</tbody>
      </table>
    </div>
    <div style="font-size:.6875rem;color:var(--mut);margin-top:8px">Označeni sodniki sodijo v vsaj 2 ligah</div>`;
}

function renderCrossStarost(wrap,d1,d2,d3,names,colors){
  const currentYear=new Date().getFullYear();
  const AGE_COLORS_MAP={'U18':'#818cf8','19–21':'#60a5fa','22–25':'#34d399','26–30':'#facc15','31–35':'#f97316','35+':'#f87171'};
  const ageGroups=['U18','19–21','22–25','26–30','31–35','35+'];

  // All teams across leagues for filter
  const allTeamsMap={};
  [d1,d2,d3].forEach((d,li)=>{
    (d.allMatches||[]).forEach(m=>{
      [m.firstTeamName,m.secondTeamName].forEach(t=>{
        if(!allTeamsMap[t])allTeamsMap[t]={liga:li,color:colors[li],name:names[li]};
      });
    });
  });

  // State
  if(!window._cxTeam1)window._cxTeam1='';
  if(!window._cxTeam2)window._cxTeam2='';

  const allTeams=Object.keys(allTeamsMap).sort();
  const teamOpts=t=>`<option value="">— Izberi ekipo —</option>`+
    [0,1,2].map(li=>`<optgroup label="${names[li]}">`+
      allTeams.filter(tn=>allTeamsMap[tn]?.liga===li)
        .map(tn=>`<option value="${tn}" ${t===tn?'selected':''}>${tn}</option>`).join('')+
      `</optgroup>`).join('');

  // Compute avg age for all leagues
  const leagueAges=[d1,d2,d3].map((d,li)=>{
    const players=[];
    const seen=new Set();
    (d.allMatches||[]).forEach(m=>{
      // Use match stats if available
    });
    // Use allMatches player names from stats - not directly available
    // Use rough estimate from match counts
    return{name:names[li],color:colors[li],avgAge:'—'};
  });

  // If teams selected, show comparison
  let compHtml='';
  if(window._cxTeam1||window._cxTeam2){
    const getTeamPlayers=(teamName,datasets)=>{
      // Try to get from current P array
      return P.filter(p=>p[F.team]===teamName&&p[F.born]>1950);
    };
    const t1players=window._cxTeam1?getTeamPlayers(window._cxTeam1):[];
    const t2players=window._cxTeam2?getTeamPlayers(window._cxTeam2):[];
    const tinfo1=allTeamsMap[window._cxTeam1];
    const tinfo2=allTeamsMap[window._cxTeam2];

    const avgAge1=t1players.length?(t1players.reduce((s,p)=>s+(currentYear-p[F.born]),0)/t1players.length).toFixed(1):'—';
    const avgAge2=t2players.length?(t2players.reduce((s,p)=>s+(currentYear-p[F.born]),0)/t2players.length).toFixed(1):'—';

    const ageData=(players)=>{
      const d={};
      ageGroups.forEach(g=>{d[g]=0;});
      players.forEach(p=>{
        const age=currentYear-p[F.born];
        const g=age<18?'U18':age<=21?'19–21':age<=25?'22–25':age<=30?'26–30':age<=35?'31–35':'35+';
        d[g]=(d[g]||0)+1;
      });
      return d;
    };
    const d1ag=ageData(t1players);
    const d2ag=ageData(t2players);

    const VW=400,VH=130,n=ageGroups.length;
    const slotW=(VW-40)/n;
    const maxV=Math.max(...ageGroups.flatMap(g=>[d1ag[g]||0,d2ag[g]||0]),1);

    const bars=ageGroups.map((g,i)=>{
      const x=20+i*slotW;
      const v1=d1ag[g]||0,v2=d2ag[g]||0;
      const bh1=Math.round((v1/maxV)*(VH-30));
      const bh2=Math.round((v2/maxV)*(VH-30));
      const c1=tinfo1?.color||colors[0];
      const c2=tinfo2?.color||colors[1];
      const bw=slotW*0.35;
      return `<rect x="${x+2}" y="${VH-25-bh1}" width="${bw}" height="${bh1}" fill="${c1}" opacity="0.8" rx="2"/>
        <rect x="${x+slotW/2}" y="${VH-25-bh2}" width="${bw}" height="${bh2}" fill="${c2}" opacity="0.8" rx="2"/>
        <text x="${x+slotW/2}" y="${VH-8}" text-anchor="middle" fill="${AGE_COLORS_MAP[g]}" font-size="8">${g}</text>`;
    }).join('');

    compHtml=`<div style="background:var(--card2);border:1px solid var(--border);border-radius:12px;padding:16px;margin-top:16px">
      <div style="display:flex;gap:16px;margin-bottom:12px;flex-wrap:wrap">
        ${window._cxTeam1?`<div style="flex:1;text-align:center">
          <div style="font-weight:700;color:${tinfo1?.color||colors[0]}">${window._cxTeam1}</div>
          <div style="font-size:.6875rem;color:${tinfo1?.color||colors[0]}">${tinfo1?.name||''}</div>
          <div style="font-family:var(--fh);font-size:1.5rem;color:${tinfo1?.color||colors[0]}">${avgAge1}</div>
          <div style="font-size:.6875rem;color:var(--mut)">povp. starost</div>
        </div>`:''}
        ${window._cxTeam2?`<div style="flex:1;text-align:center">
          <div style="font-weight:700;color:${tinfo2?.color||colors[1]}">${window._cxTeam2}</div>
          <div style="font-size:.6875rem;color:${tinfo2?.color||colors[1]}">${tinfo2?.name||''}</div>
          <div style="font-family:var(--fh);font-size:1.5rem;color:${tinfo2?.color||colors[1]}">${avgAge2}</div>
          <div style="font-size:.6875rem;color:var(--mut)">povp. starost</div>
        </div>`:''}
      </div>
      ${window._cxTeam1&&window._cxTeam2?`<svg viewBox="0 0 ${VW} ${VH}" style="width:100%;max-width:500px">${bars}</svg>`:''}
    </div>`;
  }

  wrap.innerHTML=`
    <div style="display:grid;grid-template-columns:repeat(3,1fr);gap:12px;margin-bottom:20px">
      ${[d1,d2,d3].map((d,li)=>{
        const ms=Object.values(d.matchStats||{});
        return `<div style="background:var(--card);border:1px solid var(--border);border-left:1px solid var(--border);border-radius:12px;padding:14px">
          <div style="font-size:.6875rem;color:var(--mut);margin-bottom:4px">${names[li]}</div>
          <div style="font-size:.75rem;color:${colors[li]}">${nTekem((d.allMatches||[]).filter(m=>m.status==='FINISHED').length)}</div>
        </div>`;
      }).join('')}
    </div>
    <div style="background:var(--card);border:1px solid var(--border);border-radius:12px;padding:16px;margin-bottom:16px">
      <div style="font-family:var(--fh);font-size:.72rem;color:var(--mut);margin-bottom:12px">PRIMERJAVA DVEH EKIP (cross-liga)</div>
      <div style="display:grid;grid-template-columns:1fr 1fr;gap:12px;margin-bottom:12px">
        <select onchange="window._cxTeam1=this.value;renderCrossLeague()" style="border-color:${colors[0]}60;color:${colors[0]}">
          ${teamOpts(window._cxTeam1)}
        </select>
        <select onchange="window._cxTeam2=this.value;renderCrossLeague()" style="border-color:${colors[1]}60;color:${colors[1]}">
          ${teamOpts(window._cxTeam2)}
        </select>
      </div>
      <div style="font-size:.6875rem;color:var(--mut)">Opomba: prikaže le ekipe ki so v trenutno naloženi ligi. Za cross-ligno primerjavo starostnih profilov izberi ekipo iz vsake lige.</div>
    </div>
    ${compHtml}`;
}

function renderCrossStats(wrap,d1,d2,d3,names,colors){
  const statsByLeague=[d1,d2,d3].map((d,li)=>{
    const matches=(d.allMatches||[]).filter(m=>m.status==='FINISHED');
    if(!matches.length)return{name:names[li],color:colors[li],avgPts:0,homeWinPct:0,totalMatches:0,avgDiff:0};
    const totalHome=matches.reduce((s,m)=>s+m.firstTeamScore,0);
    const totalAway=matches.reduce((s,m)=>s+m.secondTeamScore,0);
    const homeWins=matches.filter(m=>m.firstTeamScore>m.secondTeamScore).length;
    const avgDiff=matches.reduce((s,m)=>s+Math.abs(m.firstTeamScore-m.secondTeamScore),0)/matches.length;
    return{name:names[li],color:colors[li],
      avgPts:(totalHome+totalAway)/2/matches.length,
      avgHome:totalHome/matches.length,avgAway:totalAway/matches.length,
      homeWinPct:Math.round(homeWins/matches.length*100),
      totalMatches:matches.length,avgDiff};
  });

  const metrics=[
    {label:'Točke/tekmo (povp.)',key:'avgPts',unit:'',dec:1},
    {label:'Domači točke/tm',key:'avgHome',unit:'',dec:1},
    {label:'Gostje točke/tm',key:'avgAway',unit:'',dec:1},
    {label:'Domači zmagajo',key:'homeWinPct',unit:'%',dec:0},
    {label:'Povp. razlika',key:'avgDiff',unit:'',dec:1},
  ];

  const maxVals={};
  metrics.forEach(m=>{maxVals[m.key]=Math.max(...statsByLeague.map(s=>s[m.key]),1);});

  const rows=metrics.map(m=>{
    const best=statsByLeague.reduce((b,s)=>s[m.key]>b[m.key]?s:b,statsByLeague[0]);
    const bars=statsByLeague.map(s=>{
      const pct=Math.round(s[m.key]/maxVals[m.key]*100);
      const isBest=s.name===best.name;
      return `<div style="display:flex;align-items:center;gap:6px;margin-bottom:3px">
        <div style="width:70px;font-size:.6875rem;color:${s.color};white-space:nowrap;overflow:hidden">${s.name.split(' ')[0]}</div>
        <div style="flex:1;height:14px;background:rgba(255,255,255,.05);border-radius:3px;overflow:hidden">
          <div style="width:${pct}%;height:100%;background:${s.color};opacity:${isBest?1:.6};border-radius:3px;display:flex;align-items:center;padding-left:4px">
            <span style="font-size:.6875rem;color:#fff;white-space:nowrap">${m.dec===0?Math.round(s[m.key]):s[m.key].toFixed(m.dec)}${m.unit}</span>
          </div>
        </div>
      </div>`;
    }).join('');
    return `<div style="background:var(--card);border:1px solid var(--border);border-radius:10px;padding:12px">
      <div style="font-size:.6875rem;color:var(--mut);margin-bottom:8px;font-family:var(--fh)">${m.label}</div>
      ${bars}
    </div>`;
  }).join('');

  wrap.innerHTML=`
    <div style="display:grid;grid-template-columns:repeat(3,1fr);gap:12px;margin-bottom:20px">
      ${statsByLeague.map(s=>`<div style="background:var(--card);border:1px solid var(--border);border-left:1px solid var(--border);border-radius:12px;padding:14px">
        <div style="font-size:.6875rem;color:var(--mut);margin-bottom:4px">${s.name}</div>
        <div style="font-family:var(--fh);font-size:1.8rem;font-weight:800;color:${s.color}">${s.avgPts.toFixed(1)}</div>
        <div style="font-size:.6875rem;color:var(--mut)">točk/tekmo · ${nTekem(s.totalMatches)}</div>
        <div style="font-size:.7rem;margin-top:4px">Doma zmagajo: <b style="color:${s.color}">${s.homeWinPct}%</b></div>
      </div>`).join('')}
    </div>
    <div style="display:grid;grid-template-columns:repeat(auto-fill,minmax(280px,1fr));gap:12px">
      ${rows}
    </div>`;
}

function renderCrossTop(wrap,d1,d2,d3,names,colors){
  // Note: P array only has current league
  // Show top players from current loaded data with league tag
  const allPlayers=[];
  [d1,d2,d3].forEach((d,li)=>{
    // We only have allMatches in cross data, not player stats
    // Show message and use P array for currently loaded league
  });

  // Use P array (current league) + note
  const sorted=[...P].filter(p=>p[F.T]>=5).sort((a,b)=>
    b[F.toc]/Math.max(b[F.T],1)-a[F.toc]/Math.max(a[F.T],1)
  ).slice(0,20);

  const rows=sorted.map((p,i)=>{
    const tc=TEAM_COLORS[p[F.team]]||'#888';
    const t=Math.max(p[F.T],1);
    const medals=['🥇','🥈','🥉'];
    return `<div onclick="showPlayer(${P.indexOf(p)})" style="display:flex;align-items:center;gap:10px;padding:8px 0;border-bottom:1px solid rgba(255,255,255,.04);cursor:pointer">
      <span style="color:var(--mut);width:24px">${medals[i]||i+1+'.'}</span>
      <div style="flex:1">
        <div style="font-weight:600">${p[F.name]}</div>
        <div style="font-size:.7rem;color:${tc}">${p[F.team]}</div>
      </div>
      <div style="display:flex;gap:12px;font-family:var(--fh)">
        <div style="text-align:center"><div style="color:var(--acc)">${(p[F.toc]/t).toFixed(1)}</div><div style="font-size:.6875rem;color:var(--mut)">PTS</div></div>
        <div style="text-align:center"><div>${((p[F.nap]+p[F.obr])/t).toFixed(1)}</div><div style="font-size:.6875rem;color:var(--mut)">SK</div></div>
        <div style="text-align:center"><div>${(p[F.pod]/t).toFixed(1)}</div><div style="font-size:.6875rem;color:var(--mut)">AS</div></div>
        <div style="text-align:center"><div style="color:#22c55e">${(p[F.efe]/t).toFixed(1)}</div><div style="font-size:.6875rem;color:var(--mut)">EFE</div></div>
      </div>
    </div>`;
  }).join('');

  wrap.innerHTML=`
    <div style="background:var(--card2);border:1px solid var(--border);border-radius:12px;padding:14px;margin-bottom:16px;font-size:.78rem;color:var(--mut)">
      ℹ️ Prikazani so igralci trenutno naložene lige. Za primerjavo med ligami odpri vsako ligo posebej.
      Prihodnja nadgradnja: player stats API za vse 3 lige hkrati.
    </div>
    <div style="background:var(--card);border:1px solid var(--border);border-radius:12px;padding:16px">
      <div style="font-family:var(--fh);font-size:.72rem;color:var(--mut);margin-bottom:12px">TOP 20 IGRALCEV (trenutna liga · min. 5 tekem)</div>
      ${rows}
    </div>`;
}

// ═══════════════════════════════════════════════════
// REKORDI
// ═══════════════════════════════════════════════════
function getRoundLabel(m){
  const phase = m.competitions?.[0]?.competitionPhaseName || '';
  const round = m.round || 0;
  if(phase === 'Četrtfinale') return 'QF · Tekma ' + round;
  if(phase === 'Polfinale') return 'SF · Tekma ' + round;
  if(phase === 'Finale') return 'F · Tekma ' + round;
  if(phase === 'Osmina finala') return 'R16 · Tekma ' + round;
  if(phase === 'Liga za obstanek') return 'Obst. · K' + round;
  if(phase === 'Zaključni turnir') return 'ZT · K' + round;
  return 'K' + round;
}

function renderRekordi(){
  const wrap=document.getElementById('rekordi-wrap');
  if(!wrap)return;
  if(!P.length){wrap.innerHTML='<div class="empty">Naloži ligo najprej.</div>';return;}

  // ── SEASON TOTALS from P array ──
  const minT=3; // min tekem
  // Merge players with SAME playerId across teams (e.g. mid-season transfer like Mahkovic).
  // Players with different playerId (same name but different person, e.g. two Klobučars) stay separate.
  const _byPid={};
  P.forEach(p=>{
    const pid=p[F.pid];
    if(!_byPid[pid]){
      _byPid[pid]=[...p]; // clone
      // mark teams seen for combined label
      _byPid[pid]._teams=new Set([p[F.team]]);
    } else {
      const m=_byPid[pid];
      m._teams.add(p[F.team]);
      // sum all numeric stat fields
      [F.T,F.MIN,F.fg2m,F.fg2a,F.fg3m,F.fg3a,F.ftm,F.fta,F.toc,F.nap,F.obr,F.pod,F.sto,F.izs,F.izg,F.pz,F.blk,F.pre,F.pm,F.efe,F.pip,F.fb,F.sc].forEach(fi=>{m[fi]+=p[fi];});
    }
  });
  const mergedP=Object.values(_byPid).map(m=>{
    if(m._teams.size>1) m[F.team]=[...m._teams].join(' / ');
    return m;
  });
  const qualified=mergedP.filter(p=>p[F.T]>=minT);
  const t=Math.max;

  // Season record helpers
  function topN(arr,field,n=5,minGames=minT){
    return arr.filter(p=>p[F.T]>=minGames)
      .sort((a,b)=>b[field]-a[field]).slice(0,n);
  }
  function topNAvg(arr,field,n=5,minGames=minT){
    return arr.filter(p=>p[F.T]>=minGames)
      .sort((a,b)=>(b[field]/Math.max(b[F.T],1))-(a[field]/Math.max(a[F.T],1))).slice(0,n);
  }

  // ── SINGLE GAME RECORDS from matchStatsCache ──
  // Build single-game top performances
  const gameRecords=[];
  Object.entries(matchStatsCache).forEach(([mid,md])=>{
    if(!md)return;
    const mId=parseInt(mid);
    const match=allMatches.find(m=>m.id===mId);
    if(!match||match.status!=='FINISHED')return;
    const date=new Date(match.dateTime).toLocaleDateString('sl',{day:'numeric',month:'short'});
    const roundLbl=getRoundLabel(match);
    [md.firstTeam,md.secondTeam].forEach(side=>{
      if(!side?.playerStats)return;
      side.playerStats.forEach(ps=>{
        if(!ps.played||!ps.points&&!ps.totalRebounds&&!ps.assists)return;
        const name=(ps.matchTeamPlayerFirstname||'').trim()+' '+(ps.matchTeamPlayerLastname||'').trim();
        const opp=side===md.firstTeam?md.secondTeam?.teamName:md.firstTeam?.teamName;
        const rec={
          name,team:side.teamName||'',pid:ps.playerId,
          date,round:roundLbl,opp:opp||'',mId,
          pts:ps.points||0,
          reb:(ps.totalRebounds||0),
          oReb:ps.offensiveRebounds||0,
          dReb:ps.defensiveRebounds||0,
          ast:ps.assists||0,
          stl:ps.steals||0,
          blk:ps.blocksInFavor||0,
          tov:ps.turnovers||0,
          fg2m:ps.twoPM||0, fg2a:ps.twoPA||0,
          fg3m:ps.threePM||0, fg3a:ps.threePA||0,
          ftm:ps.fTM||0, fta:ps.fTA||0,
          pf:ps.foulCommited||0,
          pfRec:ps.foulReceived||0,
          min:ps.minutes||0,
          efe:ps.pIR||ps.efficiency||0,
          pip:ps.pointsInThePaint||0,
        };
        gameRecords.push(rec);
      });
    });
  });

  // ── RENDER HELPERS ──
  function sezonRow(p,val,suf=''){
    const tc=TEAM_COLORS[(p[F.team]||'').split(' / ')[0]]||'#888';
    const pIdx=P.findIndex(x=>x[F.pid]===p[F.pid]);
    const ph=playerPhotoUrl(p[F.pid]);
    const ini=p[F.name].split(' ').map(w=>w[0]).join('').slice(0,2);
    const avatar=ph?`<img src="${ph}" class="rec-avatar" onerror="this.outerHTML='<span class=\'rec-avatar-fb\' style=\'background:${tc}33;color:${tc}\'>${ini}</span>'">`:`<span class="rec-avatar-fb" style="background:${tc}33;color:${tc}">${ini}</span>`;
    return `<div style="display:flex;align-items:center;gap:10px;padding:8px 0;border-bottom:1px solid var(--border);cursor:pointer" onclick="showPlayer(${pIdx})">
      ${avatar}
      <div style="flex:1;min-width:0">
        <div style="font-weight:600;white-space:nowrap;overflow:hidden;text-overflow:ellipsis">${p[F.name]}</div>
        <div style="font-size:.75rem;color:var(--sub)">${p[F.team]}</div>
      </div>
      <div class="rek-v">${val}${suf}</div>
      <div style="font-size:.6875rem;color:var(--mut);min-width:36px;text-align:right">${p[F.T]} tm</div>
    </div>`;
  }

  function gameRow(rec,val,suf=''){
    const tc=TEAM_COLORS[rec.team]||'#888';
    const ph=playerPhotoUrl(rec.pid);
    const ini=rec.name.split(' ').map(w=>w[0]).join('').slice(0,2);
    const avatar=ph?`<img src="${ph}" class="rec-avatar" onerror="this.outerHTML='<span class=\'rec-avatar-fb\' style=\'background:${tc}33;color:${tc}\'>${ini}</span>'">`:`<span class="rec-avatar-fb" style="background:${tc}33;color:${tc}">${ini}</span>`;
    return `<div style="display:flex;align-items:center;gap:10px;padding:8px 0;border-bottom:1px solid var(--border);cursor:pointer" onclick="openMatch(${rec.mId})">
      ${avatar}
      <div style="flex:1;min-width:0">
        <div style="font-weight:600;white-space:nowrap;overflow:hidden;text-overflow:ellipsis">${rec.name}</div>
        <div style="font-size:.6875rem;color:var(--mut)">${rec.round} · vs ${rec.opp} · ${rec.date}</div>
      </div>
      <div class="rek-v">${val}${suf}</div>
    </div>`;
  }

  function card(title,color,icon,rows){
    return `<div style="background:var(--card);border:1px solid var(--border);border-left:1px solid var(--border);border-radius:12px;padding:14px">
      <div class="rek-t">${title.charAt(0)+title.slice(1).toLowerCase()}</div>
      ${rows}
    </div>`;
  }

  // ── SEASON TOTALS ──
  const seasonCards=[
    {title:'TOČKE — skupaj',color:'#f97316',icon:'🏀',
      rows:topN(qualified,F.toc).map(p=>sezonRow(p,p[F.toc])).join('')},
    {title:'TOČKE — povp./tm',color:'#f97316',icon:'🏀',
      rows:topNAvg(qualified,F.toc).map(p=>sezonRow(p,(p[F.toc]/p[F.T]).toFixed(1))).join('')},
    {title:'SKOKI skupaj — skupaj',color:'#3b82f6',icon:'💪',
      rows:[...qualified].sort((a,b)=>(b[F.nap]+b[F.obr])-(a[F.nap]+a[F.obr])).slice(0,5)
        .map(p=>sezonRow(p,p[F.nap]+p[F.obr])).join('')},
    {title:'SKOKI — povp./tm',color:'#3b82f6',icon:'💪',
      rows:[...qualified].sort((a,b)=>((b[F.nap]+b[F.obr])/b[F.T])-((a[F.nap]+a[F.obr])/a[F.T])).slice(0,5)
        .map(p=>sezonRow(p,((p[F.nap]+p[F.obr])/p[F.T]).toFixed(1))).join('')},
    {title:'NAPADALN. SKOKI — skupaj',color:'#60a5fa',icon:'⬆️',
      rows:topN(qualified,F.nap).map(p=>sezonRow(p,p[F.nap])).join('')},
    {title:'OBRAMBNI SKOKI — skupaj',color:'#60a5fa',icon:'⬇️',
      rows:topN(qualified,F.obr).map(p=>sezonRow(p,p[F.obr])).join('')},
    {title:'ASISTENCE — skupaj',color:'#10b981',icon:'🎯',
      rows:topN(qualified,F.pod).map(p=>sezonRow(p,p[F.pod])).join('')},
    {title:'ASISTENCE — povp./tm',color:'#10b981',icon:'🎯',
      rows:topNAvg(qualified,F.pod).map(p=>sezonRow(p,(p[F.pod]/p[F.T]).toFixed(1))).join('')},
    {title:'TROJKE — skupaj',color:'#a855f7',icon:'🎯',
      rows:topN(qualified,F.fg3m).map(p=>sezonRow(p,p[F.fg3m])).join('')},
    {title:'TROJKE — povp./tm',color:'#a855f7',icon:'🎯',
      rows:topNAvg(qualified,F.fg3m).map(p=>sezonRow(p,(p[F.fg3m]/p[F.T]).toFixed(1))).join('')},
    {title:'PROSTI METI — skupaj',color:'#facc15',icon:'⚪',
      rows:topN(qualified,F.fta).map(p=>sezonRow(p,p[F.fta])).join('')},
    {title:'MINUTE — skupaj',color:'#94a3b8',icon:'⏱️',
      rows:topN(qualified,F.MIN).map(p=>sezonRow(p,Math.round(p[F.MIN]),"'")).join('')},
    {title:'MINUTE — povp./tm',color:'#94a3b8',icon:'⏱️',
      rows:topNAvg(qualified,F.MIN).map(p=>sezonRow(p,(p[F.MIN]/p[F.T]).toFixed(1),"'")).join('')},
    {title:'OS. NAPAKE — skupaj',color:'#ef4444',icon:'✋',
      rows:topN(qualified,F.pz).map(p=>sezonRow(p,p[F.pz])).join('')},
    {title:'PREJETE NAPAKE — skupaj',color:'#f97316',icon:'🤚',
      rows:topN(qualified,F.izs).map(p=>sezonRow(p,p[F.izs])).join('')},
  ].map(({title,color,icon,rows})=>card(title,color,icon,rows)).join('');

  // ── SINGLE GAME RECORDS ──
  function topGame(field,n=5){
    return [...gameRecords].sort((a,b)=>b[field]-a[field]).slice(0,n);
  }

  const gameCards=[
    {title:'TOČKE — 1 tekma',color:'#f97316',icon:'🔥',
      rows:topGame('pts').map(r=>gameRow(r,r.pts)).join('')},
    {title:'SKOKI — 1 tekma',color:'#3b82f6',icon:'💪',
      rows:topGame('reb').map(r=>gameRow(r,r.reb)).join('')},
    {title:'NAPADALNI SKOKI — 1 tekma',color:'#60a5fa',icon:'⬆️',
      rows:topGame('oReb').map(r=>gameRow(r,r.oReb)).join('')},
    {title:'OBRAMBNI SKOKI — 1 tekma',color:'#60a5fa',icon:'⬇️',
      rows:topGame('dReb').map(r=>gameRow(r,r.dReb)).join('')},
    {title:'ASISTENCE — 1 tekma',color:'#10b981',icon:'🎯',
      rows:topGame('ast').map(r=>gameRow(r,r.ast)).join('')},
    {title:'TROJKE — 1 tekma',color:'#a855f7',icon:'🎯',
      rows:topGame('fg3m').map(r=>gameRow(r,r.fg3m)).join('')},
    {title:'PROSTI METI — 1 tekma',color:'#facc15',icon:'⚪',
      rows:topGame('fta').map(r=>gameRow(r,r.fta)).join('')},
    {title:'BLOKADE — 1 tekma',color:'#22d3ee',icon:'🛑',
      rows:topGame('blk').map(r=>gameRow(r,r.blk)).join('')},
    {title:'UKRADENE ŽOGE — 1 tekma',color:'#34d399',icon:'💨',
      rows:topGame('stl').map(r=>gameRow(r,r.stl)).join('')},
    {title:'MINUTE — 1 tekma',color:'#94a3b8',icon:'⏱️',
      rows:topGame('min').map(r=>gameRow(r,r.min,"'")).join('')},
    {title:'OS. NAPAKE — 1 tekma',color:'#ef4444',icon:'✋',
      rows:topGame('pf').map(r=>gameRow(r,r.pf)).join('')},
    {title:'PREJETE NAPAKE — 1 tekma',color:'#f97316',icon:'🤚',
      rows:topGame('pfRec').map(r=>gameRow(r,r.pfRec)).join('')},
  ].map(({title,color,icon,rows})=>card(title,color,icon,rows)).join('');

  // ── HALL OF SHAME ──
  const shameCards=[
    {title:'ZGREŠENI MET ZA 2 — skupaj',color:'#f87171',icon:'😬',
      rows:[...qualified].sort((a,b)=>(b[F.fg2a]-b[F.fg2m])-(a[F.fg2a]-a[F.fg2m])).slice(0,5).map(p=>sezonRow(p,p[F.fg2a]-(p[F.fg2m]||0),' zgrešenih')).join('')},
    {title:'ZGREŠENI MET ZA 3 — skupaj',color:'#f87171',icon:'😬',
      rows:[...qualified].sort((a,b)=>(b[F.fg3a]-b[F.fg3m])-(a[F.fg3a]-a[F.fg3m])).slice(0,5).map(p=>sezonRow(p,p[F.fg3a]-p[F.fg3m],' zgrešenih')).join('')},
    {title:'ZGREŠENI PROSTI METI — skupaj',color:'#f87171',icon:'😬',
      rows:[...qualified].sort((a,b)=>(b[F.fta]-b[F.ftm])-(a[F.fta]-a[F.ftm])).slice(0,5).map(p=>sezonRow(p,p[F.fta]-p[F.ftm],' zgrešenih')).join('')},
    {title:'IZGUBE ŽOGE — skupaj',color:'#f87171',icon:'💸',
      rows:topN(qualified,F.izg).map(p=>sezonRow(p,p[F.izg])).join('')},
    {title:'IZGUBE ŽOGE — povp./tm',color:'#f87171',icon:'💸',
      rows:topNAvg(qualified,F.izg).map(p=>sezonRow(p,(p[F.izg]/p[F.T]).toFixed(1))).join('')},
    {title:'ZGREŠENI MET ZA 2 — 1 tekma',color:'#fb923c',icon:'😱',
      rows:[...gameRecords].sort((a,b)=>(b.fg2a-b.fg2m)-(a.fg2a-a.fg2m)).slice(0,5).map(r=>gameRow(r,r.fg2a-r.fg2m,' zg.')).join('')},
    {title:'ZGREŠENI MET ZA 3 — 1 tekma',color:'#fb923c',icon:'😱',
      rows:[...gameRecords].sort((a,b)=>(b.fg3a-b.fg3m)-(a.fg3a-a.fg3m)).slice(0,5).map(r=>gameRow(r,r.fg3a-r.fg3m,' zg.')).join('')},
    {title:'IZGUBE ŽOGE — 1 tekma',color:'#fb923c',icon:'💸',
      rows:topGame('tov').map(r=>gameRow(r,r.tov)).join('')},
    {title:'ZGREŠENI PROSTI METI — 1 tekma',color:'#fb923c',icon:'😱',
      rows:[...gameRecords].sort((a,b)=>(b.fta-b.ftm)-(a.fta-a.ftm)).slice(0,5).map(r=>gameRow(r,r.fta-r.ftm,' zg.')).join('')},
  ].map(({title,color,icon,rows})=>card(title,color,icon,rows)).join('');

  wrap.innerHTML=`
    <div style="font-size:.8rem;color:var(--mut);margin-bottom:8px">Upoštevani igralci z najmanj ${nTekem(minT).replace('tekma','tekmo').replace('tekmi','tekmama').replace(/tekme$/,'tekmami').replace(/tekem$/,'tekmami')} · klik na tekmo odpre boxscore</div>

    <div class="sec-head">Sezonski rekordi</div>
    <div style="display:grid;grid-template-columns:repeat(auto-fill,minmax(280px,1fr));gap:12px;margin-bottom:28px">
      ${seasonCards}
    </div>

    <div class="sec-head">Rekordi v posamični tekmi</div>
    <div style="display:grid;grid-template-columns:repeat(auto-fill,minmax(280px,1fr));gap:12px;margin-bottom:28px">
      ${gameCards}
    </div>

    <div class="sec-head">Hall of shame</div>
    <div style="display:grid;grid-template-columns:repeat(auto-fill,minmax(280px,1fr));gap:12px">
      ${shameCards}
    </div>`;
  requestAnimationFrame(()=>staggerReveal(wrap,'div[style*="border-left:1px solid var(--border)"]'));
}

// ═══════════════════════════════════════════════════
// EKIPNA STATISTIKA
// ═══════════════════════════════════════════════════
function computeTeamAdvanced(){
  const teamRaw={};
  const veljavne=new Set(allMatches.map(m=>m.id));
  const posesti=side=>(side?.playerStats||[]).reduce((s,p)=>p.played
    ?s+(p.fgA||0)+0.44*(p.fTA||0)+(p.turnovers||0)-(p.offensiveRebounds||0):s,0);

  Object.entries(matchStatsCache).forEach(([matchId,ms])=>{
    if(!ms||!veljavne.has(ms.matchId))return;
    [ms.firstTeam,ms.secondTeam].forEach(side=>{
      if(!side)return;
      const tname=side.teamName||'';
      if(!tname)return;
      if(!teamRaw[tname])teamRaw[tname]={
        fg2m:0,fg2a:0,fg3m:0,fg3a:0,fgm:0,fga:0,
        ftm:0,fta:0,pts:0,
        oreb:0,dreb:0,reb:0,
        ast:0,stl:0,blk:0,tov:0,
        games:0,possNasp:0
      };
      const r=teamRaw[tname];
      r.games++;
      r.possNasp+=posesti(side===ms.firstTeam?ms.secondTeam:ms.firstTeam);
      (side.playerStats||[]).forEach(p=>{
        if(!p.played)return;
        r.fg2m+=p.twoPM||0;
        r.fg2a+=p.twoPA||0;
        r.fg3m+=p.threePM||0;
        r.fg3a+=p.threePA||0;
        r.fgm+=p.fgM||0;
        r.fga+=p.fgA||0;
        r.ftm+=p.fTM||0;
        r.fta+=p.fTA||0;
        r.pts+=p.points||0;
        r.oreb+=p.offensiveRebounds||0;
        r.dreb+=p.defensiveRebounds||0;
        r.reb+=p.totalRebounds||0;
        r.ast+=p.assists||0;
        r.stl+=p.steals||0;
        r.blk+=p.blocksInFavor||0;
        r.tov+=p.turnovers||0;
      });
    });
  });

  const wlMap={};
  allMatches.filter(m=>m.status==='FINISHED').forEach(m=>{
    [m.firstTeamName,m.secondTeamName].forEach((team,ti)=>{
      if(!wlMap[team])wlMap[team]={W:0,L:0,ptsFor:0,ptsAga:0,homeW:0,homeL:0,awayW:0,awayL:0,ptsArr:[],G:0};
      const t=wlMap[team];
      const myPts=ti===0?m.firstTeamScore:m.secondTeamScore;
      const oppPts=ti===0?m.secondTeamScore:m.firstTeamScore;
      t.ptsFor+=myPts;t.ptsAga+=oppPts;t.G++;t.ptsArr.push(myPts);
      const isHome=ti===0;
      if(myPts>oppPts){t.W++;isHome?t.homeW++:t.awayW++;}
      else{t.L++;isHome?t.homeL++:t.awayL++;}
    });
  });

  // Prag 3 tekem je na zacetku sezone tiho izpuscal ekipe: po treh kolih je
  // 1. SKL kazala 6 od 10 ekip, 2. in 3. SKL pa nic. Prag sledi sezoni.
  const _maxIgr=Math.max(0,...Object.values(teamRaw).map(r=>r.games));
  const _pragIgr=Math.max(1,Math.min(3,Math.ceil(_maxIgr/2)));
  return Object.entries(teamRaw).map(([team,r])=>{
    if(r.games<_pragIgr)return null;
    const wl=wlMap[team]||{W:0,L:0,ptsFor:0,ptsAga:0,homeW:0,homeL:0,awayW:0,awayL:0,ptsArr:[r.pts],G:r.games};
    const G=wl.G||r.games;
    const poss=Math.max(r.fga+0.44*r.fta+r.tov-r.oreb,1);
    const possNasp=Math.max(r.possNasp,1);
    // Use actual match scores (100% accurate) as pts for ratings
    const actualPtsPerG=wl.ptsFor/G;
    const actualOppPerG=wl.ptsAga/G;
    // ortg = pts per 100 possessions
    const ortg=wl.ptsFor/poss*100;
    // drtg = točke nasprotnika na 100 NJEGOVIH posesti. Prej deljeno z lastnimi
    // posestmi, zato je bila DEF RTG tu drugačna kot v tabeli tempa na Lestvici.
    const drtg=wl.ptsAga/possNasp*100;
    const netrtg=ortg-drtg;
    // TS%: actual pts / (2*(FGA + 0.44*FTA)) — numerator from real scores
    const tsDenom=2*(r.fga+0.44*r.fta);
    const ts=tsDenom>10?Math.min(wl.ptsFor/tsDenom*100, 75):0;
    const efg=r.fga>0?(r.fgm+0.5*r.fg3m)/r.fga*100:0;


    const meanPts=wl.ptsFor/G;
    const stdDev=Math.sqrt((wl.ptsArr||[]).reduce((s,x)=>s+(x-meanPts)**2,0)/((wl.ptsArr||[]).length||1));

    return {
      team,G,W:wl.W,L:wl.L,
      ptsFor:wl.ptsFor/G,ptsAga:wl.ptsAga/G,
      ortg,drtg,netrtg,ts,efg,
      fg2pct:r.fg2a>0?r.fg2m/r.fg2a*100:0,
      fg3pct:r.fg3a>0?r.fg3m/r.fg3a*100:0,
      ftpct:r.fta>0?r.ftm/r.fta*100:0,
      razlika:(wl.ptsFor-wl.ptsAga)/G, fg3pg:r.fg3m/G,
      threePtRate:r.fga>0?r.fg3a/r.fga*100:0,
      astTov:r.tov>0?r.ast/r.tov:r.ast,
      rebPg:r.reb/G,orebPg:r.oreb/G,
      pace:poss/G,
      stlPg:r.stl/G,blkPg:r.blk/G,tovPg:r.tov/G,astPg:r.ast/G,
      homeW:wl.homeW,homeL:wl.homeL,awayW:wl.awayW,awayL:wl.awayL,
      stdDev,winPct:wl.W/G*100,
    };
  }).filter(Boolean);
}

function renderTeamStats(){
  const wrap=document.getElementById('teamstats-wrap');
  if(!wrap||!P.length){if(wrap)wrap.innerHTML='<div class="empty">Naloži podatke</div>';return;}

  // 3. SKL ne beleži poskusov iz igre, skokov, podaj in izgub. Brez njih posesti,
  // učinkovitosti in TS% ni mogoče izračunati — prej je tabela kazala OFF RTG 1032,
  // TS 75 % pri vseh ekipah in 0 % trojk. Tam so samo stolpci, ki imajo podlago.
  const polna=leagueHasFullStats();
  if(!window.tsSort||(!polna&&!['razlika','pts','ptsAga','fg3pg','ft','home','away','cons'].includes(window.tsSort.col)))
    window.tsSort={col:polna?'netrtg':'razlika',asc:false};
  window.sortTS=(col)=>{
    if(window.tsSort.col===col)window.tsSort.asc=!window.tsSort.asc;
    else{window.tsSort.col=col;window.tsSort.asc=false;}
    renderTeamStats();
  };

  const data=computeTeamAdvanced();
  if(!data.length){wrap.innerHTML='<div class="empty">Ni dovolj podatkov</div>';return;}

  const sortFns={
    netrtg:t=>t.netrtg, ortg:t=>t.ortg, drtg:t=>-t.drtg,
    ts:t=>t.ts, efg:t=>t.efg, fg3:t=>t.fg3pct, fg2:t=>t.fg2pct,
    pace:t=>t.pace, astTov:t=>t.astTov, reb:t=>t.rebPg,
    stl:t=>t.stlPg, blk:t=>t.blkPg, tov:t=>-t.tovPg,
    pts:t=>t.ptsFor, ptsAga:t=>-t.ptsAga,
    razlika:t=>t.razlika, fg3pg:t=>t.fg3pg, ft:t=>t.ftpct,
    home:t=>t.homeW/(t.homeW+t.homeL||1),
    away:t=>t.awayW/(t.awayW+t.awayL||1),
    cons:t=>-t.stdDev,
  };
  const sorted=[...data].sort((a,b)=>{
    const fn=sortFns[window.tsSort.col]||sortFns[polna?'netrtg':'razlika'];
    return window.tsSort.asc?fn(a)-fn(b):fn(b)-fn(a);
  });

  function th(col,label,title,color){
    const active=window.tsSort.col===col;
    const arrow=active?(window.tsSort.asc?'↑':'↓'):'↕';
    return `<th onclick="sortTS('${col}')" title="${title||label}"
      style="text-align:center;cursor:pointer;user-select:none;white-space:nowrap;color:${active?(color||'var(--acc)'):'var(--sub)'};padding:8px 6px">
      ${label} <span style="font-size:.6875rem">${arrow}</span></th>`;
  }

  // League averages
  const avg=(key)=>data.reduce((s,t)=>s+t[key],0)/data.length;

  const rows=sorted.map((t,i)=>{
    const tc=TEAM_COLORS[t.team]||'#888';
    const netColor=t.netrtg>2?'#22c55e':t.netrtg<-2?'#ef4444':'var(--text)';
    const tsColor=t.ts>avg('ts')+2?'#22c55e':t.ts<avg('ts')-2?'#ef4444':'var(--text)';
    const homeWL=`${t.homeW}-${t.homeL}`;
    const awayWL=`${t.awayW}-${t.awayL}`;
    return `<tr onclick="showTeamDashboard('${encodeURIComponent(t.team)}')" style="cursor:pointer">
      <td style="text-align:center;color:var(--mut)">${i+1}.</td>
      <td style="font-weight:700;color:${tc};white-space:nowrap"><div style="display:flex;align-items:center;gap:8px">${teamLogoHtml(t.team,22)}<span>${t.team}</span></div></td>
      <td style="text-align:center">${t.W}-${t.L}</td>
      ${polna?`<td style="text-align:center;font-weight:700;color:${netColor}">${t.netrtg>0?'+':''}${t.netrtg.toFixed(1)}</td>
      <td style="text-align:center;color:#f97316;font-weight:600">${t.ortg.toFixed(1)}</td>
      <td style="text-align:center;color:#60a5fa;font-weight:600">${t.drtg.toFixed(1)}</td>
      <td style="text-align:center;color:${tsColor}">${t.ts.toFixed(1)}%</td>
      <td style="text-align:center">${t.fg3pct.toFixed(1)}%</td>
      <td style="text-align:center">${t.astTov.toFixed(2)}</td>
      <td style="text-align:center">${t.pace.toFixed(1)}</td>`
      :`<td style="text-align:center;font-weight:700;color:${t.razlika>0?'#22c55e':t.razlika<0?'#ef4444':'var(--text)'}">${t.razlika>0?'+':''}${t.razlika.toFixed(1)}</td>`}
      <td style="text-align:center">${t.ptsFor.toFixed(1)}</td>
      <td style="text-align:center">${t.ptsAga.toFixed(1)}</td>
      ${polna?'':`<td style="text-align:center">${t.fg3pg.toFixed(1)}</td>
      <td style="text-align:center">${t.ftpct.toFixed(1)}%</td>`}
      <td style="text-align:center;color:#22c55e;font-size:.75rem">${homeWL}</td>
      <td style="text-align:center;color:#a855f7;font-size:.75rem">${awayWL}</td>
      <td style="text-align:center;color:var(--mut);font-size:.75rem">${t.stdDev.toFixed(1)}</td>
    </tr>`;
  }).join('');

  // League leader cards
  const leaders=(polna?[
    {label:'NET RATING',col:'netrtg',val:t=>(t.netrtg>0?'+':'')+t.netrtg.toFixed(1),color:'#22c55e'},
    {label:'TRUE SHOOTING',col:'ts',val:t=>t.ts.toFixed(1)+'%',color:'#f97316'},
    {label:'PACE',col:'pace',val:t=>t.pace.toFixed(1),color:'#60a5fa'},
    {label:'AST/TOV',col:'astTov',val:t=>t.astTov.toFixed(2),color:'#a855f7'},
    {label:'DEF RATING',col:'drtg',val:t=>t.drtg.toFixed(1),color:'#60a5fa',low:true},
    {label:'KONSISTENCA',col:'cons',val:t=>t.stdDev.toFixed(1)+' σ',color:'#fbbf24',low:true},
  ]:[
    {label:'RAZLIKA NA TEKMO',col:'razlika',val:t=>(t.razlika>0?'+':'')+t.razlika.toFixed(1),color:'#22c55e'},
    {label:'NAJBOLJŠI NAPAD',col:'pts',val:t=>t.ptsFor.toFixed(1),color:'#f97316'},
    {label:'NAJBOLJŠA OBRAMBA',col:'ptsAga',val:t=>t.ptsAga.toFixed(1),color:'#60a5fa'},
    {label:'TROJKE NA TEKMO',col:'fg3pg',val:t=>t.fg3pg.toFixed(1),color:'#a855f7'},
    {label:'PROSTI METI',col:'ft',val:t=>t.ftpct.toFixed(1)+'%',color:'#60a5fa'},
    {label:'KONSISTENCA',col:'cons',val:t=>t.stdDev.toFixed(1)+' σ',color:'#fbbf24',low:true},
  ]).map(l=>{
    const best=sorted.reduce((b,t)=>{
      const fn=sortFns[l.col];
      return fn(t)>fn(b)?t:b;
    },sorted[0]);
    const tc=TEAM_COLORS[best?.team]||'#888';
    return `<div style="background:var(--card);border:1px solid var(--border);border-left:1px solid var(--border);border-radius:12px;padding:12px 14px">
      <div style="font-size:.6875rem;color:var(--mut);margin-bottom:4px">${l.label}</div>
      <div style="font-weight:700;font-size:.82rem;color:${tc}">${best?.team||'—'}</div>
      <div style="font-family:var(--fh);font-size:1.5rem;font-weight:800;color:${l.color};line-height:1.1">${best?l.val(best):'—'}</div>
    </div>`;
  }).join('');

  wrap.innerHTML=`
    <div style="display:grid;grid-template-columns:repeat(auto-fill,minmax(180px,1fr));gap:10px;margin-bottom:24px">
      ${leaders}
    </div>
    <div style="font-family:var(--fh);font-size:.75rem;letter-spacing:.08em;color:var(--mut);margin-bottom:8px">
      Ekipna statistika — klikni naslov za razvrščanje, ekipo za podrobnosti
    </div>
    <div style="overflow-x:auto;border-radius:12px;border:1px solid var(--border);margin-bottom:24px">
      <table class="standings-table">
        <thead><tr>
          <th style="text-align:center">M</th>
          <th style="text-align:left">EKIPA</th>
          <th style="text-align:center;color:var(--sub)">Z-P</th>
          ${polna?`${th('netrtg','NET RTG','Net Rating = Off - Def rating','#22c55e')}
          ${th('ortg','OFF RTG','Točke na 100 posesti','#f97316')}
          ${th('drtg','DEF RTG','Prejete točke na 100 posesti','#60a5fa')}
          ${th('ts','TS%','True Shooting %','#fbbf24')}
          ${th('fg3','3PT%','Odstotek trojk','')}
          ${th('astTov','AST/TOV','Razmerje asistence/izgube žoge','')}
          ${th('pace','PACE','Posesti na tekmo','')}`:th('razlika','+/− TM','Razlika v točkah na tekmo','#22c55e')}
          ${th('pts','PTS/TM','Točke na tekmo','#f97316')}
          ${th('ptsAga','PTS/TM PR','Prejete točke na tekmo','#60a5fa')}
          ${polna?'':`${th('fg3pg','3PT/TM','Zadete trojke na tekmo','')}
          ${th('ft','PM%','Odstotek prostih metov','')}`}
          ${th('home','DOMA','Zmage doma','#22c55e')}
          ${th('away','GOSTJE','Zmage v gosteh','#a855f7')}
          ${th('cons','σ','Konsistenca (nižje = bolj enakomerna)','#fbbf24')}
        </tr></thead>
        <tbody>${rows}</tbody>
      </table>
    </div>
    <div style="font-size:.6875rem;color:var(--mut)">
      NET RTG = Off Rating − Def Rating · TS% = točke/(2×(FGA+0.44×FTA)) · PACE = posesti/tekmo · σ = std. deviacija točk (konsistenca)
    </div>
    <div id="team-dashboard-wrap" style="margin-top:24px"></div>`;
}

function showTeamDashboard(encodedTeam){
  const team=decodeURIComponent(encodedTeam);
  const tc=TEAM_COLORS[team]||'#888';
  const wrap=document.getElementById('team-dashboard-wrap');
  if(!wrap)return;

  const data=computeTeamAdvanced();
  const t=data.find(x=>x.team===team);
  if(!t){wrap.innerHTML='';return;}

  // All teams for comparison
  const avgOrtg=data.reduce((s,x)=>s+x.ortg,0)/data.length;
  const avgDrtg=data.reduce((s,x)=>s+x.drtg,0)/data.length;
  const avgTs=data.reduce((s,x)=>s+x.ts,0)/data.length;
  const avgPace=data.reduce((s,x)=>s+x.pace,0)/data.length;
  const avgAstTov=data.reduce((s,x)=>s+x.astTov,0)/data.length;

  function statRow(label,val,avg,unit,higherBetter=true){
    const diff=val-avg;
    const better=higherBetter?diff>0:diff<0;
    const color=Math.abs(diff)>1?( better?'#22c55e':'#ef4444' ):'var(--text)';
    return `<div style="display:flex;align-items:center;gap:10px;padding:8px 0;border-bottom:1px solid rgba(255,255,255,.04)">
      <div style="flex:1;font-size:.78rem;color:var(--mut)">${label}</div>
      <div style="font-family:var(--fh);font-size:1rem;font-weight:700;color:${color};min-width:60px;text-align:right">${typeof val==='number'?val.toFixed(1):val}${unit}</div>
      <div style="font-size:.6875rem;color:${color};min-width:60px;text-align:right">${diff>0?'+':''}${diff.toFixed(1)} vs avg</div>
    </div>`;
  }

  // Last 5 form
  const matches=[...allMatches.filter(m=>m.status==='FINISHED'&&
    (m.firstTeamName===team||m.secondTeamName===team))]
    .sort((a,b)=>new Date(b.dateTime)-new Date(a.dateTime));
  const last5=matches.slice(0,5);
  const formDots=last5.map(m=>{
    const myPts=m.firstTeamName===team?m.firstTeamScore:m.secondTeamScore;
    const oppPts=m.firstTeamName===team?m.secondTeamScore:m.firstTeamScore;
    const won=myPts>oppPts;
    return `<div style="width:28px;height:28px;border-radius:50%;background:${won?'#22c55e':'#ef4444'};display:flex;align-items:center;justify-content:center;font-size:.6875rem;font-weight:700;color:#fff">${won?'Z':'P'}</div>`;
  }).join('');

  wrap.scrollIntoView({behavior:'smooth',block:'nearest'});
  wrap.innerHTML=`
    <div style="background:var(--card2);border:2px solid ${tc}30;border-radius:16px;padding:18px">
      <div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:16px;flex-wrap:wrap;gap:8px">
        <div style="font-family:var(--fh);font-size:1.1rem;font-weight:700;color:${tc}">${team}</div>
        <div style="display:flex;gap:6px">${formDots}</div>
      </div>
      <div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,260px),1fr));gap:20px">
        <div>
          ${leagueHasFullStats()?`<div style="font-family:var(--fh);font-size:.7rem;color:var(--mut);margin-bottom:8px;letter-spacing:.06em">ADVANCED METRICS</div>
          ${statRow('Net Rating',t.netrtg,0,'',true)}
          ${statRow('Off Rating',t.ortg,avgOrtg,'',true)}
          ${statRow('Def Rating',t.drtg,avgDrtg,'',false)}
          ${statRow('True Shooting',t.ts,avgTs,'%',true)}
          ${statRow('Pace',t.pace,avgPace,'',true)}
          ${statRow('AST/TOV',t.astTov,avgAstTov,'',true)}`
          :`<div style="font-family:var(--fh);font-size:.7rem;color:var(--mut);margin-bottom:8px;letter-spacing:.06em">NA TEKMO</div>
          ${statRow('Točke',t.ptsFor,data.reduce((s,x)=>s+x.ptsFor,0)/data.length,'',true)}
          ${statRow('Prejete točke',t.ptsAga,data.reduce((s,x)=>s+x.ptsAga,0)/data.length,'',false)}
          ${statRow('Razlika',t.razlika,0,'',true)}
          ${statRow('Trojke',t.fg3pg,data.reduce((s,x)=>s+x.fg3pg,0)/data.length,'',true)}`}
        </div>
        <div>
          <div style="font-family:var(--fh);font-size:.7rem;color:var(--mut);margin-bottom:8px;letter-spacing:.06em">SHOOTING & SPLITS</div>
          ${leagueHasFullStats()?`${statRow('2PT%',t.fg2pct,data.reduce((s,x)=>s+x.fg2pct,0)/data.length,'%',true)}
          ${statRow('3PT%',t.fg3pct,data.reduce((s,x)=>s+x.fg3pct,0)/data.length,'%',true)}`:''}
          ${statRow('FT%',t.ftpct,data.reduce((s,x)=>s+x.ftpct,0)/data.length,'%',true)}
          ${leagueHasFullStats()?statRow('3PT Rate',t.threePtRate,data.reduce((s,x)=>s+x.threePtRate,0)/data.length,'%',true):''}
          <div style="display:flex;gap:12px;margin-top:10px">
            <div style="flex:1;background:var(--card);border-radius:8px;padding:10px;text-align:center">
              <div style="font-size:.6875rem;color:var(--mut)">DOMA</div>
              <div style="font-family:var(--fh);font-size:1.2rem;color:#22c55e;font-weight:700">${t.homeW}-${t.homeL}</div>
              <div style="font-size:.6875rem;color:var(--mut)">${Math.round(t.homeW/(t.homeW+t.homeL||1)*100)}%</div>
            </div>
            <div style="flex:1;background:var(--card);border-radius:8px;padding:10px;text-align:center">
              <div style="font-size:.6875rem;color:var(--mut)">GOSTJE</div>
              <div style="font-family:var(--fh);font-size:1.2rem;color:#a855f7;font-weight:700">${t.awayW}-${t.awayL}</div>
              <div style="font-size:.6875rem;color:var(--mut)">${Math.round(t.awayW/(t.awayW+t.awayL||1)*100)}%</div>
            </div>
          </div>
        </div>
      </div>
    </div>`;
}

// ═══════════════════════════════════════════════════
// SODNIKI
// ═══════════════════════════════════════════════════
function showRefCross(encodedName){
  const name = decodeURIComponent(encodedName);
  const sel = document.getElementById('ref-select');
  if(sel) sel.value = name;
  renderRefTeamCross(name, window.refTeamStatsGlobal, window.teamStatsGlobal);
  // Scroll to cross section
  document.getElementById('ref-team-cross')?.scrollIntoView({behavior:'smooth',block:'nearest'});
}

function renderSodniki(){
  const wrap = document.getElementById('sodniki-wrap');
  if(!wrap) return;

  if(!Object.keys(matchStatsCache).length){
    wrap.innerHTML='<div class="empty">Naloži statistiko za podatke o sodnikih</div>';
    return;
  }

  const refStats = {};
  const teamStats = {};
  const refTeamStats = {};

  allMatches.filter(m=>m.status==='FINISHED'&&m.referee1).forEach(m=>{
    const refs=[m.referee1,m.referee2,m.referee3].filter(Boolean);
    const stats=matchStatsCache[m.id];
    const homeWon=m.firstTeamScore>m.secondTeamScore;
    const diff=Math.abs(m.firstTeamScore-m.secondTeamScore);

    const teamFouls={};
    let totalPF=0,totalFTA=0,totalFTM=0;
    if(stats){
      [stats.firstTeam,stats.secondTeam].forEach((team,ti)=>{
        const tname=team?.teamName||'';
        if(!tname)return;
        const pfc=(team.playerStats||[]).reduce((s,p)=>s+(p.foulCommited||0),0);
        const pfr=(team.playerStats||[]).reduce((s,p)=>s+(p.foulReceived||0),0);
        const fta=(team.playerStats||[]).reduce((s,p)=>s+(p.fTA||0),0);
        const ftm=(team.playerStats||[]).reduce((s,p)=>s+(p.fTM||0),0);
        teamFouls[tname]={pfc,pfr,fta,ftm,won:ti===0?homeWon:!homeWon};
        if(!teamStats[tname])teamStats[tname]={pfc:0,pfr:0,fta:0,ftm:0,games:0};
        teamStats[tname].pfc+=pfc;teamStats[tname].pfr+=pfr;
        teamStats[tname].fta+=fta;teamStats[tname].ftm+=ftm;
        teamStats[tname].games++;
        totalPF+=pfc;totalFTA+=fta;totalFTM+=ftm;
      });
    }

    refs.forEach((ref,ri)=>{
      const name=ref.person.firstName+' '+ref.person.lastName;
      if(!refStats[name])refStats[name]={name,id:ref.id,games:0,pf:0,fta:0,ftm:0,homeWins:0,coRefs:{},closeGames:0};
      const s=refStats[name];
      s.games++;s.pf+=totalPF;s.fta+=totalFTA;s.ftm+=totalFTM;
      if(homeWon)s.homeWins++;
      if(diff<=5)s.closeGames++;
      refs.forEach((r2,ri2)=>{
        if(ri2===ri)return;
        const n2=r2.person.firstName+' '+r2.person.lastName;
        s.coRefs[n2]=(s.coRefs[n2]||0)+1;
      });
      Object.entries(teamFouls).forEach(([tname,tf])=>{
        const key=name+'__'+tname;
        if(!refTeamStats[key])refTeamStats[key]={ref:name,team:tname,games:0,pfc:0,pfr:0,fta:0,ftm:0,wins:0};
        const rt=refTeamStats[key];
        rt.games++;rt.pfc+=tf.pfc;rt.pfr+=tf.pfr;rt.fta+=tf.fta;rt.ftm+=tf.ftm;
        if(tf.won)rt.wins++;
      });
    });
  });

  window.refTeamStatsGlobal=refTeamStats;
  window.teamStatsGlobal=teamStats;
  window.refStatsGlobal=refStats;

  // Current sort state
  if(!window.refSort)window.refSort={col:'games',asc:false};

  function sortRefs(col){
    if(window.refSort.col===col)window.refSort.asc=!window.refSort.asc;
    else{window.refSort.col=col;window.refSort.asc=false;}
    renderSodniki();
  }
  window.sortRefs=sortRefs;

  const sortFns={
    games:(s)=>s.games,
    pf:(s)=>s.pf/s.games,
    fta:(s)=>s.fta/s.games,
    ftpf:(s)=>s.pf>0?s.fta/s.pf:0,
    home:(s)=>s.homeWins/s.games,
    close:(s)=>s.closeGames
  };
  const sorted=Object.values(refStats).sort((a,b)=>{
    const fn=sortFns[window.refSort.col]||sortFns.games;
    return window.refSort.asc?fn(a)-fn(b):fn(b)-fn(a);
  });

  function thSort(col,label,color){
    const active=window.refSort.col===col;
    const arrow=active?(window.refSort.asc?'↑':'↓'):'↕';
    const style=active?`color:${color||'var(--acc)'};cursor:pointer`:`color:${color||'var(--sub)'};cursor:pointer;opacity:.7`;
    return `<th onclick="sortRefs('${col}')" style="${style};white-space:nowrap;text-align:center;user-select:none">
      ${label} <span style="font-size:.6875rem">${arrow}</span></th>`;
  }

  const maxPF=Math.max(...sorted.map(s=>s.pf/s.games),1);
  const mostPF=Object.values(refStats).sort((a,b)=>b.pf/b.games-a.pf/a.games)[0];
  const mostHome=Object.values(refStats).filter(s=>s.games>=10).sort((a,b)=>b.homeWins/b.games-a.homeWins/a.games)[0];
  const mostAway=Object.values(refStats).filter(s=>s.games>=10).sort((a,b)=>a.homeWins/a.games-b.homeWins/b.games)[0];
  const mostFTA=Object.values(refStats).sort((a,b)=>b.fta/b.games-a.fta/a.games)[0];
  const mostRatio=Object.values(refStats).filter(s=>s.games>=10).sort((a,b)=>b.fta/b.pf-a.fta/a.pf)[0];

  const summaryHtml=`<div style="display:grid;grid-template-columns:repeat(auto-fill,minmax(180px,1fr));gap:12px;margin-bottom:24px">
    ${[
      {icon:'🟡',label:'NAJVEČ PF/TEKMO',val:mostPF?(mostPF.pf/mostPF.games).toFixed(1):'—',name:mostPF?.name,color:'#f97316',games:mostPF?.games},
      {icon:'🏠',label:'FAVORIZIRA DOM.',val:mostHome?Math.round(mostHome.homeWins/mostHome.games*100)+'%':'—',name:mostHome?.name,color:'#22c55e',games:mostHome?.games},
      {icon:'✈️',label:'FAVORIZIRA GOSTA',val:mostAway?Math.round(mostAway.homeWins/mostAway.games*100)+'%':'—',name:mostAway?.name,color:'#60a5fa',games:mostAway?.games},
      {icon:'🎯',label:'NAJVEČ FTA/TEKMO',val:mostFTA?(mostFTA.fta/mostFTA.games).toFixed(1):'—',name:mostFTA?.name,color:'#a855f7',games:mostFTA?.games},
      {icon:'⚖️',label:'NAJVIŠJI FT/PF',val:mostRatio?(mostRatio.fta/mostRatio.pf).toFixed(2):'—',name:mostRatio?.name,color:'#22c55e',games:mostRatio?.games},
    ].map(x=>`<div style="background:var(--card);border:1px solid var(--border);border-radius:12px;padding:14px">
      <div style="font-size:.75rem;color:var(--mut);margin-bottom:4px">${x.label.charAt(0)+x.label.slice(1).toLowerCase()}</div>
      <div style="font-weight:700;font-size:.85rem;margin-bottom:2px">${x.name||'—'}</div>
      <div style="font-family:var(--fh);font-size:1.4rem;color:${x.color};line-height:1">${x.val}</div>
      <div style="font-size:.6875rem;color:var(--mut);margin-top:2px">${nTekem(x.games||0)}</div>
    </div>`).join('')}
  </div>`;

  const tableRows=sorted.map((s,i)=>{
    const avgPF=(s.pf/s.games).toFixed(1);
    const avgFTA=(s.fta/s.games).toFixed(1);
    const ftPerPF=s.pf>0?(s.fta/s.pf).toFixed(2):'—';
    const homePct=Math.round(s.homeWins/s.games*100);
    const pfPct=Math.round(s.pf/s.games/maxPF*100);
    const topCoRef=Object.entries(s.coRefs).sort((a,b)=>b[1]-a[1])[0];
    const homeColor=homePct>60?'#22c55e':homePct<40?'#60a5fa':'var(--text)';
    const ftColor=parseFloat(ftPerPF)>1.2?'#22c55e':parseFloat(ftPerPF)<0.8?'#ef4444':'var(--text)';
    const safeName=encodeURIComponent(s.name);
    return `<tr style="cursor:pointer" onclick="showRefCross('${safeName}')">
      <td style="text-align:center;color:var(--mut)">${i+1}.</td>
      <td style="font-weight:600">${s.name}</td>
      <td style="text-align:center">${s.games}</td>
      <td style="text-align:center">
        <div style="display:flex;align-items:center;justify-content:center;gap:5px">
          <div style="width:36px;height:4px;background:rgba(255,255,255,.06);border-radius:2px;overflow:hidden">
            <div style="width:${pfPct}%;height:100%;background:#f97316;border-radius:2px"></div>
          </div>
          <span style="color:#f97316;font-weight:600">${avgPF}</span>
        </div>
      </td>
      <td style="text-align:center;color:#a855f7;font-weight:600">${avgFTA}</td>
      <td style="text-align:center;color:${ftColor};font-weight:700">${ftPerPF}</td>
      <td style="text-align:center;color:${homeColor};font-weight:600">${homePct}%</td>
      <td style="text-align:center;color:var(--mut);font-size:.7rem">${topCoRef?topCoRef[0].split(' ').pop()+'('+topCoRef[1]+')':'—'}</td>
      <td style="text-align:center">${s.closeGames}</td>
    </tr>`;
  }).join('');

  const teamFoulRows=Object.entries(teamStats)
    .map(([t,s])=>({t,s}))
    .sort((a,b)=>b.s.pfc/b.s.games-a.s.pfc/a.s.games);

  if(!window.teamSort)window.teamSort={col:'pfc',asc:false};
  window.sortTeam=(col)=>{
    if(window.teamSort.col===col)window.teamSort.asc=!window.teamSort.asc;
    else{window.teamSort.col=col;window.teamSort.asc=false;}
    renderSodniki();
  };

  const teamSortFns={pfc:({s})=>s.pfc/s.games,pfr:({s})=>s.pfr/s.games,diff:({s})=>(s.pfr-s.pfc)/s.games};
  const sortedTeams=[...teamFoulRows].sort((a,b)=>{
    const fn=teamSortFns[window.teamSort.col]||teamSortFns.pfc;
    return window.teamSort.asc?fn(a)-fn(b):fn(b)-fn(a);
  });

  function thTeam(col,label,color){
    const active=window.teamSort.col===col;
    const arrow=active?(window.teamSort.asc?'↑':'↓'):'↕';
    return `<th onclick="sortTeam('${col}')" style="color:${active?color:'var(--sub)'};cursor:pointer;text-align:center;user-select:none;white-space:nowrap">
      ${label} <span style="font-size:.6875rem">${arrow}</span></th>`;
  }

  const teamFoulHtml=`<div style="font-family:var(--fh);font-size:.75rem;letter-spacing:.08em;color:var(--mut);margin:20px 0 10px">OSEBNE NAPAKE PO EKIPAH</div>
    <div style="overflow-x:auto;border-radius:12px;border:1px solid var(--border);margin-bottom:24px">
      <table class="standings-table">
        <thead><tr>
          <th style="text-align:center">M</th>
          <th style="text-align:left">EKIPA</th>
          <th style="text-align:center">TEKEM</th>
          ${thTeam('pfc','ST.PF/TM ↓','#f97316')}
          ${thTeam('pfr','PR.PF/TM','#60a5fa')}
          ${thTeam('diff','RAZLIKA','#22c55e')}
        </tr></thead>
        <tbody>${sortedTeams.map(({t,s},i)=>{
          const tc=TEAM_COLORS[t]||'#888';
          const avgPFC=(s.pfc/s.games).toFixed(1);
          const avgPFR=(s.pfr/s.games).toFixed(1);
          const diff=((s.pfr-s.pfc)/s.games).toFixed(1);
          const diffColor=parseFloat(diff)>0?'#22c55e':parseFloat(diff)<0?'#ef4444':'var(--mut)';
          return `<tr>
            <td style="text-align:center;color:var(--mut)">${i+1}.</td>
            <td style="color:${tc};font-weight:600">${t}</td>
            <td style="text-align:center;color:var(--mut)">${s.games}</td>
            <td style="text-align:center;color:#f97316;font-weight:700">${avgPFC}</td>
            <td style="text-align:center;color:#60a5fa;font-weight:700">${avgPFR}</td>
            <td style="text-align:center;color:${diffColor};font-weight:600">${parseFloat(diff)>0?'+':''}${diff}</td>
          </tr>`;
        }).join('')}</tbody>
      </table>
    </div>`;

  wrap.innerHTML=`<div class="ct-actions">${Tehnicne.button()}</div>`+summaryHtml
    +`<div style="font-family:var(--fh);font-size:.75rem;letter-spacing:.08em;color:var(--mut);margin-bottom:10px">SODNIKI — klikni za cross analizo · klikni naslov stolpca za sortiranje</div>
    <div style="overflow-x:auto;border-radius:12px;border:1px solid var(--border);margin-bottom:24px">
      <table class="standings-table">
        <thead><tr>
          <th style="text-align:center">M</th>
          <th style="text-align:left">SODNIK</th>
          ${thSort('games','TEKME','var(--acc)')}
          ${thSort('pf','PF/TM','#f97316')}
          ${thSort('fta','FTA/TM','#a855f7')}
          ${thSort('ftpf','FT/PF','#22c55e')}
          ${thSort('home','DOM%','#60a5fa')}
          <th style="text-align:center;color:var(--sub)">SO-SODNIK</th>
          ${thSort('close','TESNE','var(--sub)')}
        </tr></thead>
        <tbody>${tableRows}</tbody>
      </table>
    </div>`
    +teamFoulHtml
    +`<div style="font-family:var(--fh);font-size:.75rem;letter-spacing:.08em;color:var(--mut);margin:20px 0 10px">SODNIK × EKIPA CROSS ANALIZA</div>
    <div class="ctrls" style="margin-bottom:12px">
      <select id="ref-select" onchange="renderRefTeamCross(this.value,window.refTeamStatsGlobal,window.teamStatsGlobal)">
        <option value="">— Izberi sodnika —</option>
        ${sorted.map(s=>`<option value="${s.name}">${s.name} (${nTekem(s.games)})</option>`).join('')}
      </select>
    </div>
    <div id="ref-team-cross"></div>
    <div style="font-size:.6875rem;color:var(--mut);margin-top:12px">ST.PF=storjene | PR.PF=prejete | FTA=prosti meti | DOM%=% zmag domačina</div>`;
}

function renderRefTeamCross(refName, refTeamStats, teamStats){
  const wrap = document.getElementById('ref-team-cross');
  if(!wrap)return;
  if(!refName){wrap.innerHTML='';return;}

  if(!window.crossSort)window.crossSort={col:'games',asc:false};
  window.sortCross=(col)=>{
    if(window.crossSort.col===col)window.crossSort.asc=!window.crossSort.asc;
    else{window.crossSort.col=col;window.crossSort.asc=false;}
    renderRefTeamCross(refName,window.refTeamStatsGlobal,window.teamStatsGlobal);
  };

  const refSt=window.refStatsGlobal?.[refName];
  const refAvgPF=refSt?(refSt.pf/refSt.games):0;
  const refHomePct=refSt?Math.round(refSt.homeWins/refSt.games*100):0;

  let teams=Object.entries(refTeamStats)
    .filter(([k])=>k.startsWith(refName+'__'))
    .map(([k,v])=>({...v,teamName:k.split('__')[1]}))
    .filter(s=>s.games>=1);

  const crossSortFns={
    games:(s)=>s.games,
    pfc:(s)=>s.pfc/s.games,
    fta:(s)=>s.fta/s.games,
    ftpf:(s)=>s.pfc>0?s.fta/s.pfc:0,
    wins:(s)=>s.wins/s.games,
  };
  teams=teams.sort((a,b)=>{
    const fn=crossSortFns[window.crossSort.col]||crossSortFns.games;
    return window.crossSort.asc?fn(a)-fn(b):fn(b)-fn(a);
  });

  if(!teams.length){wrap.innerHTML='<div class="empty">Ni podatkov za tega sodnika</div>';return;}

  const refMatches=allMatches.filter(m=>
    m.status==='FINISHED'&&
    [m.referee1,m.referee2,m.referee3].filter(Boolean)
      .some(r=>r.person.firstName+' '+r.person.lastName===refName)
  );

  function thCross(col,label,color){
    const active=window.crossSort.col===col;
    const arrow=active?(window.crossSort.asc?'↑':'↓'):'↕';
    return `<th onclick="sortCross('${col}')" style="color:${active?color:'var(--sub)'};cursor:pointer;text-align:center;user-select:none;white-space:nowrap">
      ${label} <span style="font-size:.6875rem">${arrow}</span></th>`;
  }

  const rows=teams.map(s=>{
    const tc=TEAM_COLORS[s.teamName]||'#888';
    const avgPFC=(s.pfc/s.games).toFixed(1);
    const avgPFR=(s.pfr/s.games).toFixed(1);
    const avgFTA=(s.fta/s.games).toFixed(1);
    const ftPerPF=s.pfc>0?(s.fta/s.pfc).toFixed(2):'—';
    const winPct=Math.round(s.wins/s.games*100);
    const winColor=winPct>60?'#22c55e':winPct<40?'#ef4444':'var(--text)';
    const tAvg=teamStats[s.teamName];
    const tAvgPFC=tAvg?(tAvg.pfc/tAvg.games):0;
    const tAvgFTA=tAvg?(tAvg.fta/tAvg.games):0;
    const diffPFC=(parseFloat(avgPFC)-tAvgPFC).toFixed(1);
    const diffFTA=(parseFloat(avgFTA)-tAvgFTA).toFixed(1);
    const diffColor=parseFloat(diffPFC)>1?'#ef4444':parseFloat(diffPFC)<-1?'#22c55e':'var(--mut)';
    const ftaColor=parseFloat(diffFTA)>1?'#22c55e':parseFloat(diffFTA)<-1?'#ef4444':'var(--mut)';
    const safeTeam=encodeURIComponent(s.teamName);

    const teamGames=refMatches.filter(m=>
      m.firstTeamName===s.teamName||m.secondTeamName===s.teamName
    ).sort((a,b)=>new Date(a.dateTime)-new Date(b.dateTime));

    const gameRows=teamGames.map(m=>{
      const isHome=m.firstTeamName===s.teamName;
      const myScore=isHome?m.firstTeamScore:m.secondTeamScore;
      const oppScore=isHome?m.secondTeamScore:m.firstTeamScore;
      const opp=isHome?m.secondTeamName:m.firstTeamName;
      const won=myScore>oppScore;
      const date=new Date(m.dateTime).toLocaleDateString('sl',{day:'numeric',month:'short'});
      const ms2=matchStatsCache[m.id];
      let teamPFC=0;
      if(ms2){const td=isHome?ms2.firstTeam:ms2.secondTeam;teamPFC=(td?.playerStats||[]).reduce((sum,p)=>sum+(p.foulCommited||0),0);}
      return `<tr style="background:rgba(255,255,255,.02)">
        <td style="color:var(--mut);font-size:.6875rem;padding-left:24px;text-align:left">${date}</td>
        <td style="text-align:center;color:var(--mut)">K${m.round}</td>
        <td style="text-align:left">${m.firstTeamName} vs ${m.secondTeamName}</td>
        <td style="text-align:center;font-family:var(--fh);font-weight:700">${m.firstTeamScore}:${m.secondTeamScore}</td>
        <td style="text-align:center;color:${won?'#22c55e':'#ef4444'};font-weight:600">${won?'Z':'P'}</td>
        <td style="text-align:center;color:var(--mut);font-size:.6875rem">${teamPFC||'—'}</td>
      </tr>`;
    }).join('');

    return `<tr onclick="toggleRefTeamGames('${safeTeam}')" style="cursor:pointer">
      <td style="color:${tc};font-weight:600;text-align:left">
        <span id="arrow-${safeTeam}" style="display:inline-block;transition:transform .2s;margin-right:6px">▶</span>${s.teamName}
      </td>
      <td style="text-align:center">${s.games}</td>
      <td style="text-align:center;color:#f97316;font-weight:700">${avgPFC}</td>
      <td style="text-align:center;color:${diffColor};font-size:.75rem">${parseFloat(diffPFC)>0?'+':''}${diffPFC}</td>
      <td style="text-align:center;color:#a855f7;font-weight:700">${avgFTA}</td>
      <td style="text-align:center;color:${ftaColor};font-size:.75rem">${parseFloat(diffFTA)>0?'+':''}${diffFTA}</td>
      <td style="text-align:center;color:#60a5fa">${ftPerPF}</td>
      <td style="text-align:center;color:${winColor};font-weight:700">${winPct}%</td>
    </tr>
    <tr id="games-${safeTeam}" style="display:none">
      <td colspan="8" style="padding:0">
        <table style="width:100%;font-size:.72rem">
          <thead style="background:rgba(255,255,255,.03)"><tr>
            <th style="text-align:left;padding-left:24px">Datum</th>
            <th style="text-align:center">K</th>
            <th style="text-align:left">Tekma</th>
            <th style="text-align:center">Rezultat</th>
            <th style="text-align:center">Z/P</th>
            <th style="text-align:center">PF</th>
          </tr></thead>
          <tbody>${gameRows}</tbody>
        </table>
      </td>
    </tr>`;
  }).join('');

  wrap.innerHTML=`<div style="background:var(--card2);border:1px solid var(--border);border-radius:12px;padding:14px;margin-bottom:12px">
    <div style="font-size:.75rem;color:var(--mut);margin-bottom:10px">
      <div class="ct-actions">${Tehnicne.button('sodnik',refName,'Tehnične na tekmah sodnika')}</div>
      <b>${refName}</b> · ${nTekem(refSt?.games||0)} · ${refAvgPF.toFixed(1)} PF/tm · dom. ${refHomePct}%
      <span style="font-size:.6875rem;margin-left:8px">· klikni stolpec za sortiranje · klikni ekipo za tekme</span>
    </div>
    <div style="overflow-x:auto">
      <table class="standings-table" style="font-size:.78rem">
        <thead><tr>
          <th style="text-align:left">EKIPA</th>
          ${thCross('games','TM','var(--acc)')}
          ${thCross('pfc','ST.PF/TM','#f97316')}
          <th style="text-align:center;color:var(--sub)">vs AVG</th>
          ${thCross('fta','FTA/TM','#a855f7')}
          <th style="text-align:center;color:var(--sub)">vs AVG</th>
          ${thCross('ftpf','FT/PF','#60a5fa')}
          ${thCross('wins','ZMAGE%','#22c55e')}
        </tr></thead>
        <tbody>${rows}</tbody>
      </table>
    </div>
  </div>`;
}

function toggleRefTeamGames(safeTeam){
  const row=document.getElementById('games-'+safeTeam);
  const arrow=document.getElementById('arrow-'+safeTeam);
  if(!row)return;
  const isOpen=row.style.display!=='none';
  row.style.display=isOpen?'none':'table-row';
  if(arrow)arrow.style.transform=isOpen?'rotate(0deg)':'rotate(90deg)';
}

function showRefDetail(name, refStats){
  // Could expand to show per-team stats for this ref
}

// Round label helper - QF/SF/F for playoff


let agePhase = 'all';
let attPhase = 'all';

function setAgePhase(ph){
  agePhase = ph;
  ['all','rd','playoff'].forEach(p=>{
    const btn = document.getElementById('age-ph-'+p);
    if(btn) btn.classList.toggle('active', p===ph);
  });
  renderAge();
}

function setAttPhase(ph){
  attPhase = ph;
  ['all','rd','playoff'].forEach(p=>{
    const btn = document.getElementById('att-ph-'+p);
    if(btn) btn.classList.toggle('active', p===ph);
  });
  renderAttendance();
}

function toggleAnalyticsMenu(e){
  e.stopPropagation();
  const d=document.getElementById('analytics-dropdown');
  const a=document.getElementById('analytics-arrow');
  const btn=document.getElementById('analytics-btn');
  if(!d||!btn)return;
  const open=d.style.display==='block';
  if(!open){
    // Gumb je zadnji v vrstici; na ozjem zaslonu bi meni padel cez desni rob.
    btn.scrollIntoView({block:'nearest',inline:'nearest'});
    const rect=btn.getBoundingClientRect();
    d.style.top=(rect.bottom+4)+'px';
    d.style.display='block';
    const sir=d.offsetWidth||240;
    d.style.left=Math.max(8,Math.min(rect.left, innerWidth-sir-8))+'px';
    d.classList.remove('drop-in'); void d.offsetWidth; d.classList.add('drop-in');
  } else {
    d.style.display='none';
  }
  if(a)a.style.transform=open?'':'rotate(180deg)';
}
function closeAnalyticsMenu(){
  const d=document.getElementById('analytics-dropdown');
  const a=document.getElementById('analytics-arrow');
  if(d)d.style.display='none';
  if(a)a.style.transform='';
}
document.addEventListener('click',()=>closeAnalyticsMenu());


// Hero canvas animation - subtle floating orbs
function initHeroCanvas(){
  const canvas=document.getElementById('hero-canvas');
  if(!canvas)return;
  const ctx=canvas.getContext('2d');
  let W=canvas.offsetWidth,H=canvas.offsetHeight;
  canvas.width=W;canvas.height=H;

  const orbs=[
    {x:W*.15,y:H*.5,r:200,color:'249,115,22',vx:.3,vy:-.2},
    {x:W*.8,y:H*.2,r:180,color:'168,85,247',vx:-.25,vy:.3},
    {x:W*.5,y:H*.85,r:150,color:'59,130,246',vx:.2,vy:-.15},
  ];

  function draw(){
    ctx.clearRect(0,0,W,H);
    orbs.forEach(o=>{
      const g=ctx.createRadialGradient(o.x,o.y,0,o.x,o.y,o.r);
      g.addColorStop(0,`rgba(${o.color},.12)`);
      g.addColorStop(1,`rgba(${o.color},0)`);
      ctx.fillStyle=g;
      ctx.beginPath();ctx.arc(o.x,o.y,o.r,0,Math.PI*2);ctx.fill();
      o.x+=o.vx;o.y+=o.vy;
      if(o.x<-o.r||o.x>W+o.r)o.vx*=-1;
      if(o.y<-o.r||o.y>H+o.r)o.vy*=-1;
    });
    requestAnimationFrame(draw);
  }
  draw();
}

document.addEventListener('DOMContentLoaded', ()=>{try{initTheme();}catch(e){}
  (async()=>{
    try{await loadSeasonsManifest();refreshSeasonLabels();}catch(e){}
    // Naucena prednost domacega igrisca — napovedi so tudi v Pregledu, zato
    // je ne smemo cakati sele na zavihek Napovedi.
    try{
      const r=await fetch(GITHUB_RAW+'/napovedi_tocnost.json',{cache:'no-cache'});
      if(r.ok){ _tocnost=await r.json(); if(_tocnost&&_tocnost.homeElo>=0) HOME_ELO=_tocnost.homeElo; }
    }catch(e){}
    // Šele za manifestom, da zna povezava z ?s=26 odpreti arhivsko sezono.
    try{if(!routeBoot())SKL.entry();}catch(e){console.warn('routeBoot:',e);}
  })();
});

// ═══ PWA — Service Worker registracija (network-first, samoposodabljanje) ═══
if('serviceWorker' in navigator){
  window.addEventListener('load', ()=>{
    navigator.serviceWorker.register('sw.js').then(reg=>{
      // Preveri posodobitev ob vsakem zagonu
      reg.update();
      // Ko se najde nova verzija SW, jo takoj aktiviraj
      reg.addEventListener('updatefound', ()=>{
        const nw=reg.installing;
        if(!nw)return;
        nw.addEventListener('statechange', ()=>{
          if(nw.state==='installed' && navigator.serviceWorker.controller){
            // Nova verzija pripravljena → prevzemi takoj
            nw.postMessage('SKIP_WAITING');
          }
        });
      });
    }).catch(()=>{});
    // Ko nov SW prevzame krmilo, enkrat osveži stran (da dobiš svež index.html)
    let _reloaded=false;
    navigator.serviceWorker.addEventListener('controllerchange', ()=>{
      if(_reloaded)return; _reloaded=true;
      window.location.reload();
    });
  });
}
// 'Namesti aplikacijo' poziv
let _deferredPrompt=null;
window.addEventListener('beforeinstallprompt', e=>{
  e.preventDefault();
  _deferredPrompt=e;
  // Pokaži diskretni install gumb
  const btn=document.getElementById('pwa-install');
  if(btn)btn.style.display='inline-flex';
});
function pwaInstall(){
  if(!_deferredPrompt)return;
  _deferredPrompt.prompt();
  _deferredPrompt.userChoice.finally(()=>{
    _deferredPrompt=null;
    const btn=document.getElementById('pwa-install');
    if(btn)btn.style.display='none';
  });
}
window.addEventListener('appinstalled', ()=>{
  const btn=document.getElementById('pwa-install');
  if(btn)btn.style.display='none';
  try{toast('Aplikacija nameščena!','📲');}catch(e){}
});


// ═══════════════════════════════
// STANDINGS FUNCTIONS
// ═══════════════════════════════
// Vrstni red ekip z enakim številom točk. Prednost ima uradni vrstni red KZS
// (faza = ime faze). Brez njega isto pravilo, kot ga uporablja KZS, preverjeno
// na lestvicah 2025/26 in 2026/27: dokler redni del ni končan, skupna razlika v
// koših, po koncu medsebojne tekme (FIBA). Prej so medsebojne tekme veljale že
// med sezono, ko vsi pari še niso igrali, zato je bil vrstni red drugačen od
// uradnega (npr. Laško pred Gorico, Šentjur pred Heliosom).
function applyFibaTiebreakers(data, allMatchesRef, faza, official=true) {
  const tocke=t=>t.W*2+t.L, razlika=t=>t.ptsFor-t.ptsAga;
  const red=official&&faza&&_uradnaLestvica&&_uradnaLestvica[faza];
  if(red&&data.every(t=>red[t.name]!=null))
    return [...data].sort((a,b)=>tocke(b)-tocke(a)||red[a.name]-red[b.name]);
  const redni=(allMatchesRef||[]).filter(m=>(m.competitions?.[0]?.competitionPhaseName||'')==='Redni del');
  if(!faza||!redni.length||redni.some(m=>m.status!=='FINISHED'))
    return [...data].sort((a,b)=>tocke(b)-tocke(a)||razlika(b)-razlika(a)||b.ptsFor-a.ptsFor);
  const groups = {};
  data.forEach(t => {
    const key = (t.W*2 + t.L).toString();
    if(!groups[key]) groups[key] = [];
    groups[key].push(t);
  });
  const result = [];
  Object.values(groups).forEach(group => {
    if(group.length === 1) { result.push(...group); return; }
    const names = new Set(group.map(t => t.name));
    const h2h = {};
    group.forEach(t => h2h[t.name] = {W:0,L:0,ptsFor:0,ptsAga:0});
    (allMatchesRef||[]).forEach(m => {
      if(m.status !== 'FINISHED') return;
      const ph = m.competitions?.[0]?.competitionPhaseName || '';
      if(['Četrtfinale','Polfinale','Finale','Liga za obstanek','Osmina finala'].includes(ph)) return;
      if(!names.has(m.firstTeamName) || !names.has(m.secondTeamName)) return;
      const s1=m.firstTeamScore||0, s2=m.secondTeamScore||0;
      h2h[m.firstTeamName].ptsFor+=s1; h2h[m.firstTeamName].ptsAga+=s2;
      h2h[m.secondTeamName].ptsFor+=s2; h2h[m.secondTeamName].ptsAga+=s1;
      if(s1>s2){h2h[m.firstTeamName].W++;h2h[m.secondTeamName].L++;}
      else{h2h[m.secondTeamName].W++;h2h[m.firstTeamName].L++;}
    });
    group.sort((a,b)=>{
      const ha=h2h[a.name],hb=h2h[b.name];
      const d1=(hb.W-hb.L)-(ha.W-ha.L); if(d1!==0)return d1;
      const d2=(hb.ptsFor-hb.ptsAga)-(ha.ptsFor-ha.ptsAga); if(d2!==0)return d2;
      const d3=(b.ptsFor-b.ptsAga)-(a.ptsFor-a.ptsAga); if(d3!==0)return d3;
      return b.ptsFor-a.ptsFor;
    });
    result.push(...group);
  });
  result.sort((a,b)=>(b.W*2+b.L)-(a.W*2+a.L)||b.W-a.W);
  return result;
}

function computeTeamStats(matchList, phaseFilter) {
  const teams={};
  const init=name=>{if(!teams[name])teams[name]={name,T:0,W:0,L:0,ptsFor:0,ptsAga:0,homeW:0,homeL:0,awayW:0,awayL:0,form:[]};};
  [...matchList].sort((a,b)=>new Date(a.dateTime)-new Date(b.dateTime)).forEach(m=>{
    if(m.status!=='FINISHED')return;
    const ph=m.competitions?.[0]?.competitionPhaseName||'';
    if(phaseFilter&&phaseFilter!==''&&phaseFilter!=='all'&&ph!==phaseFilter)return;
    const t1=m.firstTeamName,t2=m.secondTeamName;
    const s1=m.firstTeamScore||0,s2=m.secondTeamScore||0;
    init(t1);init(t2);
    teams[t1].T++;teams[t2].T++;
    teams[t1].ptsFor+=s1;teams[t1].ptsAga+=s2;
    teams[t2].ptsFor+=s2;teams[t2].ptsAga+=s1;
    if(s1>s2){
      teams[t1].W++;teams[t1].homeW++;teams[t1].form.push(true);
      teams[t2].L++;teams[t2].awayL++;teams[t2].form.push(false);
    } else {
      teams[t2].W++;teams[t2].awayW++;teams[t2].form.push(true);
      teams[t1].L++;teams[t1].homeL++;teams[t1].form.push(false);
    }
  });
  return Object.values(teams);
}

function buildStandingsTable(data, sort, title, color, faza='Redni del'){
  if(sort==='pts'){
    const euPts=t=>t.W*2+t.L;
    data.sort((a,b)=>euPts(b)-euPts(a)||b.W-a.W);
    data=applyFibaTiebreakers(data,allMatches,faza);
  } else if(sort==='ptsdiff'){
    data.sort((a,b)=>(b.ptsFor-b.ptsAga)-(a.ptsFor-a.ptsAga));
  } else {
    data.sort((a,b)=>b.ptsFor-a.ptsFor);
  }
  const N=data.length;
  // Playoff/relegation zone thresholds
  // 1. SKL (liga1): v končnico gre prvih 7 z lestvice, osmi udeleženec je
  // Cedevita Olimpija, ki zaradi lige ABA in Eurocupa ne igra rednega dela.
  // POZOR na vlogi: Cedevita se priključi kot PRVOUVRŠČENA, sedmi z lestvice
  // pa nastopi kot osmi — zato je meja 7 in ne 8. Prednost domačega igrišča v
  // tej seriji pripada osmemu (sezona 2025/26: vse tri Cedevitine serije je
  // doma odprl nasprotnik, v finalu je Krka gostila 1. in 3. tekmo).
  let clCount, relCount;
  if(currentLeague==='liga1'){ clCount=7; relCount=1; }
  else { clCount=8; relCount=Math.max(0,N-8); }
  if(sort!=='pts'||faza!=='Redni del')clCount=relCount=0;
  const subset=allMatches.filter(m=>m.status==='FINISHED'&&m.competitions?.[0]?.competitionPhaseName===faza&&data.some(t=>t.name===m.firstTeamName));
  const lastRound=Math.max(0,...subset.map(m=>m.round));
  const previous=subset.filter(m=>m.round<lastRound);
  const old=applyFibaTiebreakers(computeTeamStats(previous,faza),subset,null,false);
  const rows=data.map((t,i)=>{
    const tc=TEAM_COLORS[t.name]||'#888';
    const diff=t.ptsFor-t.ptsAga;
    const pA=(t.ptsFor/Math.max(t.T,1)).toFixed(1),pAga=(t.ptsAga/Math.max(t.T,1)).toFixed(1);
    const form=(t.form||[]).slice(-5).map(w=>`<span class="form-dot ${w?'w':'l'}">${w?'Z':'P'}</span>`).join('');
    const euPts=t.W*2+t.L,topPts=data[0].W*2+data[0].L;
    const gb=i===0?'—':((topPts-euPts)/2).toFixed(1);
    const winPct=Math.round(t.W/Math.max(t.T,1)*100);
    // Position badge class
    let posCls = i===0?'p1':i===1?'p2':i===2?'p3':'pn';
    let zone = i<clCount?'zone-cl':(i>=N-relCount && relCount>0)?'zone-rel':'';
    const was=old.findIndex(r=>r.name===t.name),delta=was<0||!clCount?0:was-i;
    return `<tr class="${clCount&&i===clCount?'pl-cut':''} ${zone}">
      <td><span class="std-pos ${posCls} ${zone}">${i+1}</span>${delta?`<small class="pl-move" style="color:var(--${delta>0?'green':'red'})">${delta>0?'↑':'↓'}${Math.abs(delta)}</small>`:''}</td>
      <td><div class="std-team-cell">${teamLogoHtml(t.name,26)}<span class="std-team-name team-clickable" onclick="showTeamProfile('${t.name.replace(/'/g,"\\'")}')">${t.name}</span></div></td>
      <td>${t.T}</td>
      <td style="font-weight:600">${t.W}</td>
      <td style="color:var(--sub)">${t.L}</td>
      <td class="std-tc">${euPts}</td>
      <td class="col-sec" style="color:var(--mut)">${gb}</td>
      <td class="col-sec">${winPct}%</td>
      <td class="col-sec">${pA}</td><td class="col-sec" style="color:var(--mut)">${pAga}</td>
      <td class="col-sec" style="color:${diff>=0?'#22c55e':'#ef4444'};font-weight:700">${diff>=0?'+':''}${diff}</td>
      <td class="col-sec" style="font-size:.75rem">${t.homeW||0}-${t.homeL||0}</td>
      <td class="col-sec" style="font-size:.75rem">${t.awayW||0}-${t.awayL||0}</td>
      <td class="col-form"><div style="display:flex;gap:3px;justify-content:center">${form}</div></td></tr>`;
  }).join('');
  const legend = (clCount>0&&clCount<N) ? `<div class="std-legend">
    <span><i style="background:#22c55e"></i>Napreduje / Končnica</span>
    ${relCount>0?`<span><i style="background:var(--red)"></i>${currentLeague==='liga1'?'Izpad':currentLeague==='liga2'?'Skupina za obstanek':'Zunaj končnice'}</span>`:''}
    <span>↑↓ glede na prejšnje kolo · ocena po koš razliki</span>
  </div>` : '';
  // Barvna crta pred naslovom (::before) ze nosi poudarek; emoji spredaj odstranimo.
  title=String(title).replace(/^\p{Extended_Pictographic}\uFE0F?\s*/u,'');
  return `<div class="sec-head" style="--sh-c:${color}">${title}</div>
    ${legend}
    <div style="overflow-x:auto;border-radius:14px;border:1px solid var(--border)"><table class="standings-table"><thead><tr>
      <th>M</th><th style="text-align:left;padding-left:30px">EKIPA</th><th>T</th><th>Z</th><th>P</th><th>TČ</th><th class="col-sec">GB</th>
      <th class="col-sec">Z%</th><th class="col-sec">TOČ+</th><th class="col-sec">TOČ-</th><th class="col-sec">+/-</th><th class="col-sec">DOM.</th><th class="col-sec">GOST.</th><th class="col-form">FORMA</th>
    </tr></thead><tbody>${rows}</tbody></table></div>`;
}

function renderH2H(){
  const t1 = document.getElementById('h2h-team1')?.value;
  const t2 = document.getElementById('h2h-team2')?.value;
  const wrap = document.getElementById('h2h-wrap');
  if(!wrap) return;
  if(!t1 || !t2) { wrap.innerHTML = ''; return; }

  const matches = allMatches.filter(m =>
    m.status === 'FINISHED' &&
    ((m.firstTeamName === t1 && m.secondTeamName === t2) ||
     (m.firstTeamName === t2 && m.secondTeamName === t1))
  ).sort((a,b) => new Date(a.dateTime) - new Date(b.dateTime));

  if(!matches.length) {
    wrap.innerHTML = `<div class="empty" style="margin-top:12px">Ni medsebojnih tekem med ${t1} in ${t2}</div>`;
    return;
  }

  const c1 = TEAM_COLORS[t1]||'#f97316', c2 = TEAM_COLORS[t2]||'#3b82f6';
  let w1=0, w2=0, pts1=0, pts2=0;
  matches.forEach(m => {
    const isT1home = m.firstTeamName === t1;
    const s1 = isT1home ? m.firstTeamScore : m.secondTeamScore;
    const s2 = isT1home ? m.secondTeamScore : m.firstTeamScore;
    pts1 += s1; pts2 += s2;
    if(s1 > s2) w1++; else w2++;
  });

  const rows = matches.map(m => {
    const isT1home = m.firstTeamName === t1;
    const s1 = isT1home ? m.firstTeamScore : m.secondTeamScore;
    const s2 = isT1home ? m.secondTeamScore : m.firstTeamScore;
    const date = new Date(m.dateTime).toLocaleDateString('sl',{day:'numeric',month:'short',year:'2-digit'});
    const phase = m.competitions?.[0]?.competitionPhaseName || 'Redni del';
    const t1win = s1 > s2;
    return `<tr>
      <td style="color:var(--mut);font-size:.72rem">${date}</td>
      <td style="color:var(--mut);font-size:.6875rem">${phase}</td>
      <td style="font-weight:${t1win?700:400};color:${t1win?c1:'var(--sub)'}">${t1}</td>
      <td style="font-family:var(--fh);font-size:1rem;text-align:center">
        <span style="color:${t1win?c1:'var(--sub)'}">${s1}</span>
        <span style="color:var(--mut);margin:0 4px">:</span>
        <span style="color:${!t1win?c2:'var(--sub)'}">${s2}</span>
      </td>
      <td style="font-weight:${!t1win?700:400};color:${!t1win?c2:'var(--sub)'}">${t2}</td>
    </tr>`;
  }).join('');

  wrap.innerHTML = `
    <div style="display:flex;align-items:center;gap:16px;margin-bottom:12px;flex-wrap:wrap">
      <div style="font-family:var(--fh);font-size:1.2rem;color:${c1}">${t1}</div>
      <div style="text-align:center">
        <div style="font-family:var(--fh);font-size:2rem">
          <span style="color:${w1>w2?c1:'var(--mut)'}">${w1}</span>
          <span style="color:var(--mut);margin:0 8px">–</span>
          <span style="color:${w2>w1?c2:'var(--mut)'}">${w2}</span>
        </div>
        <div style="font-size:.6875rem;color:var(--mut)">${nTekem(matches.length)} · točke: ${pts1}:${pts2}</div>
      </div>
      <div style="font-family:var(--fh);font-size:1.2rem;color:${c2}">${t2}</div>
    </div>
    <div style="overflow-x:auto"><table class="standings-table">
      <thead><tr>
        <th>Datum</th><th>Faza</th>
        <th style="color:${c1}">${t1}</th>
        <th>Rezultat</th>
        <th style="color:${c2}">${t2}</th>
      </tr></thead>
      <tbody>${rows}</tbody>
    </table></div>`;
}

// ═══════════════════════════════════════════════════
// TEMPO IN UČINKOVITOST NA 100 POSESTI
// ═══════════════════════════════════════════════════
// Surove številke na tekmo so odvisne od tempa: ekipa, ki igra hitro, ima
// vec posesti in zato vec tock, ne da bi bila boljsa. Normalizacija na 100
// posesti to odpravi.
//
//   posesti = meti iz igre − napadalni skoki + izgube + 0,44 × prosti meti
//
// Koeficient 0,44 je ustaljena ocena, koliko prostih metov konca posest
// (del jih je iz prekrskov v napadu in tehnicnih, ki je ne koncajo).
//
// 3. SKL tega nima: KZS tam ne belezi poskusov metov, napadalnih skokov in
// izgub, FIBA pa te lige ne pokriva, zato ni od kod dopolniti.
function computeTeamPace(){
  const t = {};
  const vzemi = n => t[n] || (t[n] = {tekme:0, poss:0, toc:0, tocPrejete:0, possNasprotnik:0, manjka:false});
  Object.entries(matchStatsCache||{}).forEach(([mid, md])=>{
    if(!md || !md.firstTeam || !md.secondTeam) return;
    const strani = ['firstTeam','secondTeam'].map(k=>{
      const ps = md[k].playerStats || [];
      const v = f => ps.reduce((s,p)=>s+(p[f]||0),0);
      const fga = v('twoPA') + v('threePA');
      return {
        ime: md[k].teamName,
        toc: v('points'),
        poss: fga - v('offensiveRebounds') + v('turnovers') + 0.44*v('fTA'),
        celo: fga > 0,
      };
    });
    strani.forEach((a,i)=>{
      const b = strani[1-i];
      const e = vzemi(a.ime);
      e.tekme++;
      if(!a.celo || !b.celo){ e.manjka = true; return; }
      e.poss += a.poss; e.possNasprotnik += b.poss;
      e.toc += a.toc;   e.tocPrejete += b.toc;
    });
  });
  return Object.entries(t).map(([ime,e])=>{
    if(e.manjka || e.poss <= 0) return null;
    const ort = e.toc/e.poss*100, drt = e.tocPrejete/e.possNasprotnik*100;
    return {ime, tekme:e.tekme, tempo:e.poss/e.tekme, ort, drt, net:ort-drt};
  }).filter(Boolean).sort((a,b)=>b.net-a.net);
}

function renderTempo(){
  const wrap = document.getElementById('tempo-wrap');
  if(!wrap) return;
  const lg = (typeof getLg==='function') ? getLg() : null;
  const vrstice = computeTeamPace();
  if(!vrstice.length){
    // Pri 3. SKL ni smiselno obljubljati, da bo kdaj prislo.
    wrap.innerHTML = (lg && lg.fiba === false)
      ? `<div class="empty" style="font-size:.78rem">Za ${lg.short} tempa ni mogoče izračunati — v zapisnik se ne vnašajo poskusi metov, napadalni skoki in izgube.</div>`
      : '';
    return;
  }
  const maxT = Math.max(...vrstice.map(r=>r.tempo));
  const minT = Math.min(...vrstice.map(r=>r.tempo));
  const barva = v => v>0 ? 'var(--green)' : 'var(--red)';
  wrap.innerHTML = `
    <div class="pregled-sec-h" style="margin-top:28px">Tempo in učinkovitost</div>
    <div style="font-size:.74rem;color:var(--mut);font-family:var(--fm);margin-bottom:12px;line-height:1.5">
      Na 100 posesti — tako hitre in počasne ekipe postanejo primerljive.
      <b>NAP</b> je koliko točk ekipa doseže, <b>OBR</b> koliko jih prejme, <b>NETO</b> razlika.
    </div>
    <div style="overflow-x:auto;border-radius:var(--r-lg);border:1px solid var(--border)">
    <table class="standings-table"><thead><tr>
      <th style="text-align:left;padding-left:14px">EKIPA</th>
      <th>TEMPO</th><th>NAP</th><th>OBR</th><th>NETO</th>
    </tr></thead><tbody>
    ${vrstice.map(r=>{
      const tc = TEAM_COLORS[normalizeTeamName(r.ime)] || 'var(--sub)';
      const delez = maxT>minT ? (r.tempo-minT)/(maxT-minT) : 0.5;
      return `<tr>
        <td style="text-align:left;padding-left:14px">
          <span class="std-team-name team-clickable" onclick="showTeamProfile('${r.ime.replace(/'/g,"\\'")}')"
            style="cursor:pointer;font-weight:600">${r.ime}</span></td>
        <td><span style="font-family:var(--fs)">${r.tempo.toFixed(1)}</span>
          <div style="height:3px;border-radius:2px;background:rgba(255,255,255,.07);margin-top:3px">
            <div style="height:100%;width:${Math.round(delez*100)}%;background:var(--sub);border-radius:2px"></div></div></td>
        <td style="font-family:var(--fs)">${r.ort.toFixed(1)}</td>
        <td style="font-family:var(--fs)">${r.drt.toFixed(1)}</td>
        <td style="font-family:var(--fs);font-weight:700;color:${barva(r.net)}">${r.net>0?'+':''}${r.net.toFixed(1)}</td>
      </tr>`;}).join('')}
    </tbody></table></div>`;
}

// Izid primerjave z uradno statistiko KZS (scripts/verify_uradno.py). Samo za
// tekočo sezono: datoteka pove stanje zadnje posodobitve.
let _preverjanje;
async function renderPreverjeno(){
  const el=document.getElementById('preverjeno-wrap');
  if(!el)return;
  if(_preverjanje===undefined){
    try{ const r=await fetch(GITHUB_RAW+'/preverjanje.json',{cache:'no-cache'}); _preverjanje=r.ok?await r.json():null; }
    catch(e){ _preverjanje=null; }
  }
  const d=_preverjanje, l=d&&d.lige&&d.lige[currentLeague];
  if(!l||_currentSeason!==SEASON_ID){el.innerHTML='';return;}
  const t=new Date(d.preverjeno);
  const kdaj=`${t.getDate()}. ${t.getMonth()+1}. ob ${t.getHours()}:${String(t.getMinutes()).padStart(2,'0')}`;
  const ok=l.igralciUjema===l.igralcev&&l.ekipeUjema===l.ekip;
  el.innerHTML=`<div class="preverjeno${ok?'':' ne'}"><svg class="ic" aria-hidden="true"><use href="#i-tarca"/></svg><span>${ok
    ?`Ujema se z uradno statistiko KZS: ${nIgralcev(l.igralcev)} in ${l.ekip} ekip, preverjeno ${kdaj}.`
    :`Pri primerjavi z uradno statistiko KZS je ${l.igralcev-l.igralciUjema+l.ekip-l.ekipeUjema} odstopanj, preverjeno ${kdaj}. Popravek sledi ob naslednji posodobitvi.`}</span></div>`;
}

function renderStandings(){
  const wrap=document.getElementById('standings-wrap');
  if(!wrap||!allMatches.length)return;
  renderPreverjeno();

  // Repopulate H2H dropdowns with current league teams only
  // Iz tekem, ne iz LEAGUES.teams: ta je le rezerva, imena pa se morajo natanko
  // ujemati s tekmami ('Branik ' ima v podatkih KZS presledek na koncu).
  const lgTeams=[...new Set(allMatches
    .filter(m=>!['Četrtfinale','Polfinale','Finale','Osmina finala'].includes(m.competitions?.[0]?.competitionPhaseName||''))
    .map(m=>[m.firstTeamName,m.secondTeamName]).flat().filter(Boolean))].sort();
  ['h2h-team1','h2h-team2'].forEach((id,i)=>{
    const el=document.getElementById(id);
    if(!el)return;
    const prev=el.value;
    el.innerHTML=`<option value="">Ekipa ${i+1}</option>`;
    lgTeams.forEach(t=>{const o=document.createElement('option');o.value=o.textContent=t;el.appendChild(o);});
    if(prev&&lgTeams.includes(prev))el.value=prev;
  });
  const sort=document.getElementById('standings-sort')?.value||'pts';
  const lg=getLg();
  let html='';
  if(currentLeague==='liga3'){
    // Vzhod/Zahod vzamemo iz podatkov (competitionPhaseGroupName), ne iz
    // trdo kodiranega seznama ekip — ta bi bil naslednjo sezono napačen.
    const rdM=allMatches.filter(m=>m.competitions?.[0]?.competitionPhaseName==='Redni del');
    const grpOf=m=>m.competitions?.[0]?.competitionPhaseGroupName||'';
    const VZHOD=new Set(rdM.filter(m=>/vzhod/i.test(grpOf(m)))
                           .flatMap(m=>[m.firstTeamName,m.secondTeamName]));
    html+=buildStandingsTable(computeTeamStats(rdM.filter(m=>/vzhod/i.test(grpOf(m))),'Redni del').filter(t=>VZHOD.has(t.name)),sort,'VZHOD','#60a5fa');
    html+=buildStandingsTable(computeTeamStats(rdM.filter(m=>!/vzhod/i.test(grpOf(m))),'Redni del').filter(t=>!VZHOD.has(t.name)),sort,'ZAHOD','#f97316');
  } else {
    html+=buildStandingsTable(computeTeamStats(allMatches,'Redni del'),sort,'Redni del',lg.color||'#22c55e');
    if(currentLeague==='liga1'){
      // Brez tega bralec ne more razumeti, zakaj se v končnico uvrsti prvih 7
      // in od kod v pajku Cedevita, ki je na lestvici sploh ni.
      html+=`<div style="display:flex;gap:11px;align-items:flex-start;background:var(--card);
        border:1px solid var(--border);border-radius:12px;padding:13px 15px;margin-top:12px">
        <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="var(--mut)" stroke-width="2"
             stroke-linecap="round" style="flex-shrink:0;margin-top:1px">
          <circle cx="12" cy="12" r="9"/><path d="M12 11v5"/><path d="M12 8h.01"/></svg>
        <div style="font-size:.78rem;color:var(--sub);line-height:1.55">
          <strong style="color:var(--text)">Zakaj v končnico prvih sedem.</strong>
          Cedevita Olimpija zaradi lige ABA in Eurocupa ne igra rednega dela, zato je na tej
          lestvici ni. Končnici se pridruži kot prvouvrščena, sedmi z lestvice pa nastopi kot
          osmi — in prav osmi ima v tej seriji prednost domačega igrišča.
        </div>
      </div>`;
    }
    if(currentLeague==='liga2'){
      // Liga za obstanek: carry over H2H from redni del + new obstanek games
      const obstMatches = allMatches.filter(m=>m.status==='FINISHED'&&
        m.competitions?.[0]?.competitionPhaseName==='Liga za obstanek');
      if(obstMatches.length){
        const obstTeams = new Set(obstMatches.flatMap(m=>[m.firstTeamName,m.secondTeamName]));
        // Include carried-over H2H from redni del between these teams
        const rdH2H = allMatches.filter(m=>m.status==='FINISHED'&&
          m.competitions?.[0]?.competitionPhaseName==='Redni del'&&
          obstTeams.has(m.firstTeamName)&&obstTeams.has(m.secondTeamName));
        const allObstMatches = [...rdH2H, ...obstMatches];
        const od=computeTeamStats(allObstMatches,'');
        const odFiltered=od.filter(t=>obstTeams.has(t.name));
        if(odFiltered.length)html+=buildStandingsTable(odFiltered,sort,'LIGA ZA OBSTANEK (vklj. medsebojni redni del)','#f97316','Liga za obstanek');
      }
    }
  }
  const series=computePlayoffSeries();
  const byPhase={};
  ['Osmina finala','Četrtfinale','Polfinale','Finale'].forEach(p=>{const s=series.filter(x=>x.phase===p);if(s.length)byPhase[p]=s;});
  if(Object.keys(byPhase).length){
    html+=`<div style="font-family:var(--fh);font-size:1rem;letter-spacing:.06em;margin:20px 0 10px;color:var(--sub)">KONČNICA</div>`;
    html+=renderBracketHTML(byPhase,{'Osmina finala':'#60a5fa','Četrtfinale':'#a855f7','Polfinale':'#f97316','Finale':'#fbbf24'});
  }
  // ── Liga za obstanek (mini-liga, ne bracket) ──
  const obstMs=allMatches.filter(m=>m.status==='FINISHED'&&m.competitions?.[0]?.competitionPhaseName==='Liga za obstanek');
  if(obstMs.length){
    const tbl={};
    obstMs.forEach(m=>{
      const t1=m.firstTeamName,t2=m.secondTeamName;
      const s1=m.firstTeamScore,s2=m.secondTeamScore;
      [t1,t2].forEach(t=>{if(!tbl[t])tbl[t]={t,w:0,l:0,pf:0,pa:0,g:0};});
      tbl[t1].g++;tbl[t2].g++;tbl[t1].pf+=s1;tbl[t1].pa+=s2;tbl[t2].pf+=s2;tbl[t2].pa+=s1;
      if(s1>s2){tbl[t1].w++;tbl[t2].l++;}else{tbl[t2].w++;tbl[t1].l++;}
    });
    const rows=Object.values(tbl).sort((a,b)=>b.w-a.w||(b.pf-b.pa)-(a.pf-a.pa));
    let html2=`<div style="font-family:var(--fh);font-size:1rem;letter-spacing:.06em;margin:28px 0 10px;color:#ef4444">LIGA ZA OBSTANEK</div>
      <div style="overflow-x:auto;border-radius:14px;border:1px solid var(--border)"><table class="standings-table"><thead><tr><th>M</th><th style="text-align:left;padding-left:14px">EKIPA</th><th>T</th><th>Z</th><th>P</th><th>+/−</th></tr></thead><tbody>`;
    rows.forEach((r,i)=>{
      const tc=TEAM_COLORS[r.t]||'#888';const diff=r.pf-r.pa;
      html2+=`<tr><td style="text-align:center;color:var(--mut)">${i+1}.</td>
        <td><div class="std-team-cell"><span class="std-team-bar" style="background:${tc}"></span>${teamLogoHtml(r.t,22)}<span class="std-team-name team-clickable" onclick="showTeamProfile('${r.t.replace(/'/g,"\\'")}')">${r.t}</span></div></td>
        <td style="text-align:center">${r.g}</td><td style="text-align:center;color:#22c55e;font-weight:700">${r.w}</td>
        <td style="text-align:center;color:#ef4444">${r.l}</td>
        <td style="text-align:center;color:${diff>=0?'#22c55e':'#ef4444'}">${diff>0?'+':''}${diff}</td></tr>`;
    });
    html2+='</tbody></table></div>';
    html+=html2;
  }
  wrap.innerHTML='<div class="ct-actions"><button class="ct-btn" onclick="showTab(\'simulator\')">Simuliraj razplet →</button></div>'+html;
}

function computePlayoffSeries(){
  const playoffPhases=['Osmina finala','Četrtfinale','Polfinale','Finale','Liga za obstanek'];
  const aggregatePhases=currentLeague==='liga3'?new Set(['Osmina finala','Četrtfinale']):new Set();
  const series={};
  allMatches.forEach(m=>{
    const phase=m.competitions?.[0]?.competitionPhaseName||'';
    if(!playoffPhases.includes(phase))return;
    const a=m.firstTeamName,b=m.secondTeamName;
    const key=phase+'|'+[a,b].sort().join('|');
    if(!series[key]){
      // 1. SKL Finale is best-of-5 (3 wins); everything else best-of-3 (2 wins)
      const winsNeeded = (currentLeague==='liga1' && phase==='Finale') ? 3 : 2;
      series[key]={phase,t1:a,t2:b,w1:0,w2:0,pts1:0,pts2:0,matches:[],games:[],done:false,live:false,winsNeeded,isAggregate:aggregatePhases.has(phase)};
    }
    const s=series[key];
    s.matches.push(m);
    const finished=m.status==='FINISHED';
    const isLive=m.status==='LIVE';
    if(isLive)s.live=true;
    const sc1=m.firstTeamScore||0,sc2=m.secondTeamScore||0;
    // Normalize scores to t1/t2 orientation
    const myS1=s.t1===a?sc1:sc2, myS2=s.t1===a?sc2:sc1;
    s.games.push({s1:myS1,s2:myS2,finished,live:isLive,date:m.dateTime});
    if(finished){
      if(sc1>sc2){if(s.t1===a)s.w1++;else s.w2++;}else{if(s.t2===b)s.w2++;else s.w1++;}
      if(s.t1===a){s.pts1+=sc1;s.pts2+=sc2;}else{s.pts1+=sc2;s.pts2+=sc1;}
    }
  });
  Object.values(series).forEach(s=>{
    s.games.sort((a,b)=>new Date(a.date)-new Date(b.date));
    if(s.isAggregate){
      const playedAll=s.games.filter(g=>g.finished).length>=2;
      s.done=playedAll;s.winner=s.done?(s.pts1>s.pts2?s.t1:s.t2):null;
    }else{
      const need=s.winsNeeded||2;
      s.done=s.w1>=need||s.w2>=need;
      s.winner=s.w1>=need?s.t1:s.w2>=need?s.t2:null;
    }
  });
  return Object.values(series);
}

function seriesCard(s){
  const c1=TEAM_COLORS[s.t1]||'#888',c2=TEAM_COLORS[s.t2]||'#888';
  const w1=s.winner===s.t1,w2=s.winner===s.t2;
  const sc1=s.isAggregate?s.pts1:s.w1,sc2=s.isAggregate?s.pts2:s.w2;
  const isChamp=s.phase==='Finale'&&s.done;
  // Game-by-game results
  const gamesHtml=s.games.map((g,i)=>{
    if(g.live)return `<span class="pbgame live">● ${g.s1}:${g.s2}</span>`;
    if(g.finished)return `<span class="pbgame">${g.s1}:${g.s2}</span>`;
    return `<span class="pbgame" style="opacity:.4">T${i+1}</span>`;
  }).join('');
  const seriesType=s.isAggregate?'SEŠTEVEK':(s.winsNeeded===3?'NA 3 ZMAGE':'NA 2 ZMAGI');
  return `<div class="pbseries ${s.live?'live':''} ${isChamp?'champ':''}">
    <div class="pbseries-tag">${s.live?'V ŽIVO':seriesType}</div>
    <div class="pbteam ${w1?'win':w2?'lose':''}">
      ${teamLogoHtml(s.t1,22)}
      <span class="pbteam-name" style="color:${c1}">${s.t1}</span>
      <span class="pbteam-score">${sc1}</span>
    </div>
    <div class="pbteam ${w2?'win':w1?'lose':''}">
      ${teamLogoHtml(s.t2,22)}
      <span class="pbteam-name" style="color:${c2}">${s.t2}</span>
      <span class="pbteam-score">${sc2}</span>
    </div>
    ${s.games.length?`<div class="pbgames">${gamesHtml}</div>`:''}
  </div>`;
}

function renderBracketHTML(byPhase,phaseColors){
  const phaseOrder=['Osmina finala','Četrtfinale','Polfinale','Finale'];
  const present=phaseOrder.filter(p=>byPhase[p]);
  if(!present.length)return '';
  const lastPhase=present[present.length-1];
  const lastSeries=byPhase[lastPhase]||[];
  // The deciding series = last phase IF it's a single series (true final).
  // If last phase has multiple series (e.g. 3.SKL "Polfinale" is actually the last round
  // with 2 parallel series), there is no single champion yet.
  const isTrueFinal = lastSeries.length===1;
  const decidingSeries = isTrueFinal ? lastSeries[0] : null;

  let cols='';
  present.forEach(ph=>{
    const color=phaseColors[ph]||'#888';
    const cards=byPhase[ph].map(s=>seriesCard(s)).join('');
    cols+=`<div class="pbcol" style="--pbc-c:${color}">
      <div class="pbcol-title">${ph}</div>
      ${cards}
    </div>`;
  });

  // Champion column
  let champCol='';
  if(decidingSeries){
    if(decidingSeries.done&&decidingSeries.winner){
      const cc=TEAM_COLORS[decidingSeries.winner]||'#fbbf24';
      champCol=`<div class="pbchamp-col">
        <div class="pbchamp">
          <div class="pbchamp-trophy">🏆</div>
          <div style="display:flex;justify-content:center;margin-bottom:8px">${teamLogoHtml(decidingSeries.winner,44)}</div>
          <div class="pbchamp-lbl">Prvak</div>
          <div class="pbchamp-name" style="color:${cc}">${decidingSeries.winner}</div>
        </div>
      </div>`;
    }else{
      champCol=`<div class="pbchamp-col">
        <div class="pbchamp pbchamp-pending">
          <div class="pbchamp-trophy">🏆</div>
          <div class="pbchamp-lbl">Prvak</div>
          <div class="pbchamp-name" style="color:var(--mut)">?</div>
        </div>
      </div>`;
    }
  } else if(lastSeries.length>1){
    // Last round still has multiple series → champion undecided
    const allDone=lastSeries.every(s=>s.done);
    champCol=`<div class="pbchamp-col">
      <div class="pbchamp pbchamp-pending">
        <div class="pbchamp-trophy">🏆</div>
        <div class="pbchamp-lbl">Prvak</div>
        <div class="pbchamp-name" style="color:var(--mut)">${allDone?'Čaka finale':'?'}</div>
      </div>
    </div>`;
  }
  return `<div class="pbracket"><div class="pbracket-inner">${cols}${champCol}</div></div>`;
}

/* ===================== MLADI (scouting) ===================== */
let _ML_MANIFEST = null;       // mladi_manifest.json (SI)
let _ML_AGES = {};             // naložene SI starosti
let _ML_STATE = { country:'si', age:'u18', rank:'1.A', segment:'regular', born:'all', team:'all', sort:'ppg' };
const ML_MIN_GP = 4;          // pod toliko tekem => zvezdica (majhen vzorec)
// Hrvaška (HKS) + Srbija (KSS) — obe poln boxscore
let _HR_MANIFEST = null;
let _HR_AGES = {};
let _HR_STATE = { age:'u17', team:'all', sort:'indexpg', metric:'indexpg' };
let _SRB_MANIFEST = null;
let _SRB_AGES = {};
let _SRB_STATE = { age:'u17', team:'all', sort:'indexpg', metric:'indexpg' };
let _BG_MANIFEST = null;
let _BG_AGES = {};
let _BG_STATE = { age:'u19', team:'all', sort:'indexpg', metric:'indexpg', born:'all' };

async function renderMladi(){
  const wrap = document.getElementById('ml-wrap');
  if(!wrap) return;
  if(_ML_STATE.view==='shortlist'){ await mlRenderShortlist(); return; }
  if(_ML_STATE.country==='hr'){ await renderMladiBox('hr'); return; }
  if(_ML_STATE.country==='srb'){ await renderMladiBox('srb'); return; }
  if(_ML_STATE.country==='bg'){ await renderMladiBox('bg'); return; }
  // === SLOVENIJA ===
  if(!_ML_MANIFEST){
    wrap.innerHTML = `<div class="ml-empty">Nalagam mladinske podatke…</div>`;
    try{
      const r = await fetch(seasonFileUrl('mladi_manifest'),{cache:'no-cache'});
      if(!r.ok) throw new Error('HTTP '+r.status);
      _ML_MANIFEST = await r.json();
    }catch(e){
      wrap.innerHTML = `<div class="ml-empty">Mladinski podatki še niso naloženi v repo.<br><span style="font-size:.72rem;color:var(--mut)">Naloži <code>mladi_manifest.json</code> + <code>mladi_u18/u16/u14.json</code> v <code>data/</code>. (${e.message})</span></div>`;
      return;
    }
    const ages = Object.keys(_ML_MANIFEST.ages);
    if(!ages.includes(_ML_STATE.age)) _ML_STATE.age = ages[0];
  }
  await mlEnsureAge(_ML_STATE.age);
  drawMladi();
}

async function mlEnsureAge(age){
  if(_ML_AGES[age]) return true;
  const wrap = document.getElementById('ml-wrap');
  const meta = _ML_MANIFEST.ages[age];
  if(!meta) return false;
  if(wrap) wrap.innerHTML = `<div class="ml-empty">Nalagam ${meta.label}…</div>`;
  try{
    const r = await fetch(GITHUB_RAW+'/'+meta.file,{cache:'no-cache'});
    if(!r.ok) throw new Error('HTTP '+r.status);
    _ML_AGES[age] = await r.json();
    // poskrbi, da je izbrani rang veljaven za to starost
    const ranks = Object.keys(_ML_AGES[age].ranks);
    if(!ranks.includes(_ML_STATE.rank)) _ML_STATE.rank = ranks[0];
    return true;
  }catch(e){
    if(wrap) wrap.innerHTML = `<div class="ml-empty">Napaka pri nalaganju ${meta.label}. (${e.message})</div>`;
    return false;
  }
}

// "KVAL SKL" ni ime nicesar; kvalifikacije niso rang lige.
function mlRankLabel(rk){
  if(rk==='KVAL') return 'Kvalifikacije';
  if(rk==='2.')   return '2. SKL';
  return rk+' SKL';
}
// Pri kvalifikacijah fazi nista "redni del" in "zakljucni turnir": KZS ju vodi
// kot Kvalifikacije in Predkvalifikacije (slednje so izlocilne, zato jih zajem
// uvrsti med "finals").
function mlSegLabel(seg){
  if(_ML_STATE.rank==='KVAL') return seg==='finals' ? 'Predkvalifikacije' : 'Kvalifikacije';
  return seg==='finals' ? 'Zaključni turnir' : 'Redni del';
}
function mlCat(){
  const age = _ML_AGES[_ML_STATE.age];
  if(!age) return null;
  const izbrani = age.ranks[_ML_STATE.rank];
  const ima = r => r && (((r.regular||[]).length) || ((r.finals||[]).length));
  if(ima(izbrani)) return izbrani;
  // Jeseni so odigrane samo kvalifikacije, redne lige pa so prazne — brez tega
  // se je zavihek odprl na 1.A in pokazal "Ni igralcev za izbrane filtre".
  const prviSPodatki = Object.keys(age.ranks).find(k=>ima(age.ranks[k]));
  if(prviSPodatki){
    if(_ML_STATE.rank!==prviSPodatki) _ML_STATE.rank = prviSPodatki;
    return age.ranks[prviSPodatki];
  }
  return izbrani || age.ranks[Object.keys(age.ranks)[0]];
}
function mlRows(){
  const c = mlCat();
  if(!c) return [];
  return (_ML_STATE.segment==='finals' ? c.finals : c.regular) || [];
}

// z-score helper: vrne {mu,sd} za dano skupino vrednosti
function mlStats(vals){
  const n = vals.length; if(!n) return {mu:0,sd:0};
  const mu = vals.reduce((a,b)=>a+b,0)/n;
  const sd = Math.sqrt(vals.reduce((a,b)=>a+(b-mu)**2,0)/n) || 1;
  return {mu,sd};
}

// Skupni preklopnik države (SI / HR / SRB / ★)
function mlCountrySeg(){
  const slN = (typeof mlGetShortlist==='function')?mlGetShortlist().length:0;
  // Hrvaska, Srbija in Bolgarija so odstranjene — stran se osredotoca na
  // slovensko kosarko. Zajem zanje (fetch_hks/srb/bg) ostane, podatki ravno
  // tako; ce jih kdaj znova potrebujemo, se vrnejo z eno vrstico.
  return `<div class="ml-ctrls"><div class="ml-seg ml-country-seg">
    <button class="${_ML_STATE.view!=='shortlist'?'active':''}" onclick="mlSetCountry('si')">🇸🇮 Slovenija</button>
    <button class="ml-sl-tab-btn ${_ML_STATE.view==='shortlist'?'active':''}" onclick="mlShowShortlist()">★<span class="ml-sl-count" style="${slN?'':'display:none'}">${slN}</span></button>
  </div></div>`;
}
async function mlSetCountry(c){
  _ML_STATE.view = 'country';
  if(_ML_STATE.country===c){ renderMladi(); return; }
  _ML_STATE.country = c;
  renderMladi();
}
function mlShowShortlist(){
  _ML_STATE.view = 'shortlist';
  mlRenderShortlist();
}

/* =========== BOXSCORE DRŽAVE (HR Hrvaška, SRB Srbija) — poln boxscore =========== */
const BOX_METRICS = [
  {k:'indexpg', label:'Indeks', desc:'učinkovitost (PIR)'},
  {k:'aa',      label:'All-around', desc:'točke+skoki+asist.'},
  {k:'ppg',     label:'Točke', desc:'na tekmo'},
  {k:'rpg',     label:'Skoki', desc:'na tekmo'},
  {k:'apg',     label:'Asist.', desc:'na tekmo'},
];
const BOX_MIN_GP = 4;
// konfiguracija po državi
const BOX_CFG = {
  hr:  { flag:'🇭🇷', c1:'#e11d2a', c2:'#ff6b6b', manifest:'hks_manifest.json',
         get M(){return _HR_MANIFEST;}, set M(v){_HR_MANIFEST=v;},
         A:_HR_AGES, S:_HR_STATE,
         intro:'Hrvaške mladinske lige imajo <b>poln boxscore</b> za vsako tekmo — zato iščemo dragulje po učinkovitosti (indeks, all-around, met), ne le po točkah.',
         labelClean:s=>s.replace(/Prvenstvo Hrvatske za /,'').replace(/ \(.*\)/,''),
         miss:'Naloži <code>hks_manifest.json</code> + <code>hks_u13/u15/u17/u19.json</code> v <code>data/</code>.' },
  srb: { flag:'🇷🇸', c1:'#c6363c', c2:'#e8636a', manifest:'srb_manifest.json',
         get M(){return _SRB_MANIFEST;}, set M(v){_SRB_MANIFEST=v;},
         A:_SRB_AGES, S:_SRB_STATE,
         intro:'Srbska kadetska liga (Triglav KLS) ima <b>poln boxscore</b> za vsako tekmo — iščemo dragulje po učinkovitosti (indeks, all-around, met).',
         labelClean:s=>s.replace(/Triglav KLS — /,'').replace(/ARDU JLS — /,'').replace(/ \(.*\)/,''),
         miss:'Naloži <code>srb_manifest.json</code> + <code>srb_u17.json</code> v <code>data/</code>.' },
  bg:  { flag:'🇧🇬', c1:'#0d8a3e', c2:'#3bc46d', manifest:'bg_manifest.json', hasBorn:true,
         get M(){return _BG_MANIFEST;}, set M(v){_BG_MANIFEST=v;},
         A:_BG_AGES, S:_BG_STATE,
         intro:'Bolgarske mladinske lige (BFB) imajo <b>poln boxscore IN letnike</b> — edina poleg Slovenije z obojim. Iščemo po učinkovitosti in starosti (mlajši, ki že dominirajo).',
         labelClean:s=>s.replace(/Fantje /,'').replace(/Юноши /,'').replace(/ \(BFB\)/,'').replace(/ \(.*\)/,''),
         miss:'Naloži <code>bg_manifest.json</code> + <code>bg_u19/u16/u15.json</code> v <code>data/</code>.' },
};

async function renderMladiBox(country){
  const cfg = BOX_CFG[country];
  const wrap = document.getElementById('ml-wrap');
  if(!cfg.M){
    wrap.innerHTML = `${mlCountrySeg()}<div class="ml-empty">Nalagam podatke…</div>`;
    try{
      const r = await fetch(seasonFileUrl(cfg.manifest.replace(/\.json$/,'')),{cache:'no-cache'});
      if(!r.ok) throw new Error('HTTP '+r.status);
      cfg.M = await r.json();
    }catch(e){
      wrap.innerHTML = `${mlCountrySeg()}<div class="ml-empty">Podatki še niso v repo.<br><span style="font-size:.72rem;color:var(--mut)">${cfg.miss} (${e.message})</span></div>`;
      return;
    }
    const ages = Object.keys(cfg.M.ages);
    if(!ages.includes(cfg.S.age)) cfg.S.age = ages[0];
  }
  await boxEnsureAge(country, cfg.S.age);
  drawMladiBox(country);
}

async function boxEnsureAge(country, age){
  const cfg = BOX_CFG[country];
  if(cfg.A[age]) return true;
  const wrap = document.getElementById('ml-wrap');
  const meta = cfg.M.ages[age];
  if(!meta) return false;
  if(wrap) wrap.innerHTML = `${mlCountrySeg()}<div class="ml-empty">Nalagam ${meta.label}…</div>`;
  try{
    const r = await fetch(GITHUB_RAW+'/'+meta.file,{cache:'no-cache'});
    if(!r.ok) throw new Error('HTTP '+r.status);
    cfg.A[age] = await r.json();
    return true;
  }catch(e){
    if(wrap) wrap.innerHTML = `${mlCountrySeg()}<div class="ml-empty">Napaka pri nalaganju ${meta.label}. (${e.message})</div>`;
    return false;
  }
}

function drawMladiBox(country){
  const cfg = BOX_CFG[country];
  const S = cfg.S;
  const wrap = document.getElementById('ml-wrap');
  const a = cfg.A[S.age];
  if(!a){ wrap.innerHTML = `${mlCountrySeg()}<div class="ml-empty">Ni podatkov.</div>`; return; }
  const all = a.players;
  const qual = all.filter(p=>p.gp>=BOX_MIN_GP);
  const metric = S.metric;
  const z = mlStats(qual.map(p=>p[metric]));
  all.forEach(p=>{ p._z = z.sd ? (p[metric]-z.mu)/z.sd : 0; });
  const teams = [...new Set(all.map(p=>p.team))].sort((x,y)=>x.localeCompare(y));
  const minGp = S.minGp||0;
  const query = (S.q||'').toLowerCase().trim();
  const bornFilter = S.born||'all';
  let rows = all.slice();
  if(S.team!=='all') rows = rows.filter(p=>p.team===S.team);
  if(minGp>0) rows = rows.filter(p=>p.gp>=minGp);
  if(bornFilter!=='all') rows = rows.filter(p=>String(p.born)===String(bornFilter));
  if(query) rows = rows.filter(p=>p.name.toLowerCase().includes(query) || p.team.toLowerCase().includes(query));
  rows.sort((x,y)=> (y[S.sort]||0) - (x[S.sort]||0));
  const prospects = qual.slice().sort((x,y)=>y[metric]-x[metric]).slice(0,6);
  const ageKeys = Object.keys(cfg.M.ages);
  const mlabel = (BOX_METRICS.find(m=>m.k===metric)||{}).label || metric;
  const isFinals = a.kind && a.kind.includes('završni');
  const maxGp = Math.max(...all.map(p=>p.gp), 1);
  const bornYears = cfg.hasBorn ? [...new Set(all.map(p=>p.born).filter(Boolean))].sort((a,b)=>b-a) : [];

  wrap.innerHTML = `
    ${mlCountrySeg()}
    <div class="ml-hero">
      <h2 style="background:linear-gradient(135deg,${cfg.c1},${cfg.c2});-webkit-background-clip:text;background-clip:text;-webkit-text-fill-color:transparent">${cfg.flag} ${a.label}</h2>
      <p>${a.kind ? `<span class="ml-hr-kind" style="background:${cfg.c1}26;color:${cfg.c2}">${a.kind}</span><br>` : ''}${cfg.intro}${isFinals ? ' <b>Manjši vzorec</b> (le državni zaključni turnir).' : ''}</p>
    </div>

    ${ageKeys.length>1 ? `
    <div class="ml-ctrls">
      <div class="ml-seg ml-cat-seg ml-hr-seg">
        ${ageKeys.map(k=>`<button class="${S.age===k?'active':''}" onclick="boxSetAge('${country}','${k}')">${cfg.labelClean(cfg.M.ages[k].label)}</button>`).join('')}
      </div>
    </div>` : ''}

    <div class="ml-ctrls">
      <div class="ml-seg ml-rank-seg ml-metric-seg">
        ${BOX_METRICS.map(m=>`<button class="${metric===m.k?'active':''}" onclick="boxSetMetric('${country}','${m.k}')">${m.label}</button>`).join('')}
      </div>
    </div>

    <div class="ml-ctrls ml-filter-row">
      <input type="text" class="ml-search" placeholder="Išči igralca ali ekipo…" value="${(S.q||'').replace(/"/g,'&quot;')}"
        oninput="boxSearch('${country}',this.value)">
      ${teams.length>1 ? `
      <select onchange="boxSet('${country}','team',this.value)">
        <option value="all"${S.team==='all'?' selected':''}>Vse ekipe</option>
        ${teams.map(t=>`<option value="${t.replace(/"/g,'&quot;')}"${S.team===t?' selected':''}>${t}</option>`).join('')}
      </select>` : ''}
      ${cfg.hasBorn && bornYears.length ? `
      <select onchange="boxSet('${country}','born',this.value)">
        <option value="all"${bornFilter==='all'?' selected':''}>Vsi letniki</option>
        ${bornYears.map(y=>`<option value="${y}"${String(bornFilter)===String(y)?' selected':''}>${y}</option>`).join('')}
      </select>` : ''}
    </div>

    <div class="ml-ctrls ml-mingp-row">
      <label class="ml-mingp-lbl">Najmanj tekem: <b>${minGp||'vse'}</b></label>
      <input type="range" class="ml-mingp-slider" min="0" max="${maxGp}" step="1" value="${minGp}"
        oninput="boxMinGp('${country}',this.value)" style="accent-color:${cfg.c1}">
    </div>

    ${(query||minGp>0||bornFilter!=='all') ? `<div class="ml-note ml-filter-info">Prikazanih ${nIgralcev(rows.length)}${query?` za "${query}"`:''}${bornFilter!=='all'?`, letnik ${bornFilter}`:''}${minGp>0?`, min ${nTekem(minGp)}`:''}. <a onclick="boxClearFilter('${country}')" style="color:${cfg.c2};cursor:pointer">počisti</a></div>` : ''}

    ${prospects.length && S.team==='all' ? `
      <div class="ml-section-title"><span class="dot" style="background:${cfg.c1}"></span>Dragulji — ${mlabel}</div>
      <div class="ml-note">Igralci, ki najbolj izstopajo po izbrani metriki (min ${nTekem(BOX_MIN_GP)}).</div>
      <div class="ml-prospect-grid">
        ${prospects.map(p=>`
          <div class="ml-prospect ml-hr-prospect" style="--pc:${cfg.c1}" onclick="boxProfile('${country}','${p.name.replace(/'/g,"\\'")}','${(p.team||'').replace(/'/g,"\\'")}')">
            <span class="ml-born-badge ml-hr-badge" style="background:${cfg.c1}">${cfg.hasBorn&&p.born?`'`+String(p.born).slice(2):p.gp+'T'}</span>
            <div class="ml-pname">${p.name}</div>
            <div class="ml-pteam">${cfg.hasBorn?(p.born?'letnik '+p.born:'')+' · '+nTekem(p.gp):p.team}</div>
            <div class="ml-pstat"><b style="color:${cfg.c2}">${(p[metric]||0).toFixed(1)}</b><span>${mlabel}</span></div>
            <div class="ml-pz" style="color:${cfg.c2}">${p.ppg.toFixed(1)}p · ${p.rpg.toFixed(1)}r · ${p.apg.toFixed(1)}a</div>
          </div>`).join('')}
      </div>` : ''}

    <div class="ml-section-title"><span class="dot" style="background:${cfg.c1}"></span>Lestvica</div>
    <div class="ml-note"><span class="ml-star">*</span> = manj kot ${nTekem(BOX_MIN_GP)}. σ = koliko nad povprečjem lige po metriki <b>${mlabel}</b>.</div>
    ${rows.length ? `
    <div class="ml-table-wrap">
      <table class="ml-table">
        <thead><tr>
          <th>#</th><th>Igralec</th>${cfg.hasBorn?'<th>Let.</th>':''}<th>T</th>
          <th>${mlabel}</th><th class="ml-c-z">PPG</th><th class="ml-c-z">IDX</th><th>σ</th>
        </tr></thead>
        <tbody>
          ${rows.map((p,i)=>{
            const small = p.gp<BOX_MIN_GP;
            return `<tr onclick="boxProfile('${country}','${p.name.replace(/'/g,"\\'")}','${(p.team||'').replace(/'/g,"\\'")}')">
              <td class="ml-rank">${i+1}</td>
              <td><div class="ml-pl-cell"><div><div class="ml-pl-name">${p.name}${small?'<span class="ml-star">*</span>':''}</div>${p.team?`<div class="ml-pl-team">${p.team}</div>`:''}</div></div></td>
              ${cfg.hasBorn?`<td class="ml-c-born">${p.born||'—'}</td>`:''}
              <td>${p.gp}</td>
              <td class="ml-ppg" style="color:${cfg.c2}">${(p[metric]||0).toFixed(1)}</td>
              <td class="ml-c-z">${p.ppg.toFixed(1)}</td>
              <td class="ml-c-z">${p.indexpg.toFixed(1)}</td>
              <td>${mlZBadge(p._z)}</td>
            </tr>`;
          }).join('')}
        </tbody>
      </table>
    </div>` : `<div class="ml-empty">Ni igralcev za izbiro.</div>`}
  `;
}

function boxSet(country,key,val){ BOX_CFG[country].S[key]=val; drawMladiBox(country); }
function boxSetMetric(country,m){ const S=BOX_CFG[country].S; S.metric=m; S.sort=m; drawMladiBox(country); }
// iskanje: preriši le rezultate (ne celega bloka), da iskalnik obdrži fokus
let _boxSearchT=null;
function boxSearch(country,val){
  BOX_CFG[country].S.q = val;
  clearTimeout(_boxSearchT);
  _boxSearchT = setTimeout(()=>boxRedrawResults(country), 120);
}
function boxMinGp(country,val){
  BOX_CFG[country].S.minGp = +val;
  // posodobi oznako takoj
  const lbl = document.querySelector('.ml-mingp-lbl b');
  if(lbl) lbl.textContent = +val||'vse';
  clearTimeout(_boxSearchT);
  _boxSearchT = setTimeout(()=>boxRedrawResults(country), 80);
}
function boxClearFilter(country){
  const S=BOX_CFG[country].S; S.q=''; S.minGp=0; S.born='all'; drawMladiBox(country);
}
// preriši samo del z dragulji+lestvico (ohrani kontrole/fokus)
function boxRedrawResults(country){
  const cfg=BOX_CFG[country], S=cfg.S, a=cfg.A[S.age];
  if(!a) return;
  const all=a.players, metric=S.metric;
  const minGp=S.minGp||0, query=(S.q||'').toLowerCase().trim(), bornFilter=S.born||'all';
  let rows=all.slice();
  if(S.team!=='all') rows=rows.filter(p=>p.team===S.team);
  if(minGp>0) rows=rows.filter(p=>p.gp>=minGp);
  if(bornFilter!=='all') rows=rows.filter(p=>String(p.born)===String(bornFilter));
  if(query) rows=rows.filter(p=>p.name.toLowerCase().includes(query)||(p.team||'').toLowerCase().includes(query));
  rows.sort((x,y)=>(y[S.sort]||0)-(x[S.sort]||0));
  const mlabel=(BOX_METRICS.find(m=>m.k===metric)||{}).label||metric;
  const nCols=cfg.hasBorn?8:7;
  // info vrstica
  const info=document.querySelector('.ml-filter-info');
  if(info){
    if(query||minGp>0||bornFilter!=='all'){ info.style.display=''; info.innerHTML=`Prikazanih ${nIgralcev(rows.length)}${query?` za "${query}"`:''}${bornFilter!=='all'?`, letnik ${bornFilter}`:''}${minGp>0?`, min ${nTekem(minGp)}`:''}. <a onclick="boxClearFilter('${country}')" style="color:${cfg.c2};cursor:pointer">počisti</a>`; }
    else info.style.display='none';
  }
  // tabela
  const tbody=document.querySelector('.ml-table tbody');
  if(tbody){
    tbody.innerHTML = rows.map((p,i)=>{
      const small=p.gp<BOX_MIN_GP;
      return `<tr onclick="boxProfile('${country}','${p.name.replace(/'/g,"\\'")}','${(p.team||'').replace(/'/g,"\\'")}')">
        <td class="ml-rank">${i+1}</td>
        <td><div class="ml-pl-cell"><div><div class="ml-pl-name">${p.name}${small?'<span class="ml-star">*</span>':''}</div>${p.team?`<div class="ml-pl-team">${p.team}</div>`:''}</div></div></td>
        ${cfg.hasBorn?`<td class="ml-c-born">${p.born||'—'}</td>`:''}
        <td>${p.gp}</td>
        <td class="ml-ppg" style="color:${cfg.c2}">${(p[metric]||0).toFixed(1)}</td>
        <td class="ml-c-z">${p.ppg.toFixed(1)}</td>
        <td class="ml-c-z">${p.indexpg.toFixed(1)}</td>
        <td>${mlZBadge(p._z)}</td>
      </tr>`;
    }).join('') || `<tr><td colspan="${nCols}" style="text-align:center;padding:20px;color:var(--mut)">Ni zadetkov.</td></tr>`;
  }
}
async function boxSetAge(country,age){
  const S=BOX_CFG[country].S;
  if(S.age===age) return;
  S.age=age; S.team='all';
  const ok = await boxEnsureAge(country,age);
  if(ok) drawMladiBox(country);
}

function boxProfile(country, name, team){
  const cfg = BOX_CFG[country];
  const a = cfg.A[cfg.S.age];
  const p = a.players.find(x=>x.name===name && x.team===team);
  if(!p) return;
  const games = (p.trend||[]).slice().sort((x,y)=>(x.d||'').localeCompare(y.d||''));
  const fmtDate = d => { if(!d) return '—'; let m=d.match(/(\w+) (\d+), (\d+)/); if(m) return `${m[2]}. ${m[1].slice(0,3)}`; m=d.match(/(\d{4})-(\d{2})-(\d{2})/); return m?`${m[3]}.${m[2]}.`:d; };
  const gamesHtml = games.map(g=>{
    const win=g.w===true, loss=g.w===false;
    const score = (g.ts!=null&&g.os!=null)?`${g.ts}:${g.os}`:'—';
    return `<div class="ml-game-row">
      <span class="ml-game-date">${fmtDate(g.d)}</span>
      <span class="ml-game-wl ${win?'w':(loss?'l':'')}">${win?'Z':(loss?'P':'·')}</span>
      <span class="ml-game-opp">${g.home?'':'@ '}${g.opp}</span>
      <span class="ml-game-score">${score}</span>
      <span class="ml-game-pts">${g.pts}<small>t</small></span>
    </div>`;
  }).join('');
  document.getElementById('ml-modal-body').innerHTML = `
    <div class="ml-prof-head">
      <div>
        <h3 class="ml-prof-name">${p.name}</h3>
        <div class="ml-prof-meta">${cfg.hasBorn ? (p.born?`letnik ${p.born} · `:'') + nTekem(p.gp) : `${p.team} · #${p.no} · ${nTekem(p.gp)}`}</div>
      </div>
      <button class="ml-star-btn ${mlInShortlist(country,p.name,p.team)?'on':''}" onclick="mlToggleShortlist('${country}','${p.name.replace(/'/g,"\\'")}','${p.team.replace(/'/g,"\\'")}','${cfg.S.age}',this)" title="Dodaj na shortlist">${mlInShortlist(country,p.name,p.team)?'★':'☆'}</button>
    </div>
    <div class="ml-prof-stats">
      <div class="ml-prof-stat"><b>${p.ppg.toFixed(1)}</b><span>točk</span></div>
      <div class="ml-prof-stat"><b>${p.rpg.toFixed(1)}</b><span>skokov</span></div>
      <div class="ml-prof-stat"><b>${p.apg.toFixed(1)}</b><span>asist.</span></div>
    </div>
    <div class="ml-prof-stats" style="margin-top:8px">
      <div class="ml-prof-stat"><b>${p.indexpg.toFixed(1)}</b><span>indeks</span></div>
      <div class="ml-prof-stat"><b>${p.spg.toFixed(1)}</b><span>ukraden.</span></div>
      <div class="ml-prof-stat"><b>${p.bpg.toFixed(1)}</b><span>blokad</span></div>
    </div>

    ${boxTrendChart(games, cfg)}
    ${boxRadar(p, a.players, cfg)}

    <div class="ml-section-title" style="font-size:.95rem"><span class="dot" style="background:${cfg.c1}"></span>Met</div>
    <table class="ml-box-table">
      <tr><td>Za 2 točki</td><td>${p.fg2}%</td></tr>
      <tr><td>Za 3 točke</td><td>${p.fg3}% (${p.fg3a_total} poskusov)</td></tr>
      <tr><td>Prosti meti</td><td>${p.ft}%</td></tr>
      <tr><td>Minute / tekmo</td><td>${p.mpg}</td></tr>
      <tr><td>Največ točk v tekmi</td><td>${p.ptsMax}</td></tr>
    </table>
    <div class="ml-section-title" style="font-size:.95rem"><span class="dot" style="background:${cfg.c1}"></span>Tekme</div>
    <div class="ml-note" style="margin-top:-6px">Vse tekme po vrsti: datum, rezultat, točke.</div>
    <div class="ml-games">${gamesHtml}</div>
  `;
  pokaziOverlay('ml-modal');
}

/* ===== SHORTLIST (priljubljeni, localStorage) ===== */
const ML_SL_KEY = 'mladi_shortlist_v1';
function mlGetShortlist(){
  try{ return JSON.parse(localStorage.getItem(ML_SL_KEY)||'[]'); }catch(e){ return []; }
}
function mlSaveShortlist(list){
  try{ localStorage.setItem(ML_SL_KEY, JSON.stringify(list)); }catch(e){}
}
function mlInShortlist(country,name,team){
  return mlGetShortlist().some(x=>x.country===country&&x.name===name&&x.team===team);
}
function mlToggleShortlist(country,name,team,age,btn){
  let list = mlGetShortlist();
  const i = list.findIndex(x=>x.country===country&&x.name===name&&x.team===team);
  if(i>=0){ list.splice(i,1); if(btn){btn.classList.remove('on');btn.textContent='☆';} }
  else { list.push({country,name,team,age,added:Date.now()}); if(btn){btn.classList.add('on');btn.textContent='★';} }
  mlSaveShortlist(list);
  mlUpdateShortlistBadge();
}
function mlUpdateShortlistBadge(){
  const n = mlGetShortlist().length;
  const badges = document.querySelectorAll('.ml-sl-count');
  badges.forEach(b=>{ b.textContent = n; b.style.display = n?'':'none'; });
}

// Pridobi igralca iz naložene lige (za shortlist/primerjavo)
function mlFindPlayer(country, name, team, age){
  const cfg = BOX_CFG[country];
  if(!cfg) return null;
  const a = cfg.A[age];
  if(!a) return null;
  return a.players.find(x=>x.name===name && x.team===team) || null;
}

// Shortlist pogled — render
async function mlRenderShortlist(){
  const wrap = document.getElementById('ml-wrap');
  const list = mlGetShortlist();
  if(!list.length){
    wrap.innerHTML = `${mlCountrySeg()}
      <div class="ml-sl-bar"><button class="ml-sl-tab active">Shortlist</button></div>
      <div class="ml-empty">Tvoj shortlist je prazen.<br><span style="font-size:.72rem;color:var(--mut)">Odpri igralca in klikni ★, da ga dodaš sem.</span></div>`;
    return;
  }
  // poskrbi, da so potrebne lige naložene
  for(const it of list){
    const cfg = BOX_CFG[it.country];
    if(cfg && !cfg.A[it.age]){
      try{
        if(!cfg.M){ const r=await fetch(seasonFileUrl(cfg.manifest.replace(/\.json$/,'')),{cache:'no-cache'}); cfg.M=await r.json(); }
        const meta=cfg.M.ages[it.age];
        if(meta){ const r=await fetch(GITHUB_RAW+'/'+meta.file,{cache:'no-cache'}); cfg.A[it.age]=await r.json(); }
      }catch(e){}
    }
  }
  const rows = list.map(it=>{
    const p = mlFindPlayer(it.country, it.name, it.team, it.age);
    return {it, p};
  });
  const flagOf = c => BOX_CFG[c]?.flag || (c==='si'?'🇸🇮':'');
  const colorOf = c => BOX_CFG[c]?.c1 || '#3bd6c6';

  wrap.innerHTML = `${mlCountrySeg()}
    <div class="ml-sl-bar"><button class="ml-sl-tab active">Shortlist (${list.length})</button>
      ${list.length>=2?`<button class="ml-sl-compare-btn" onclick="mlOpenCompare()">⇄ Primerjaj</button>`:''}
    </div>
    <div class="ml-note">Tvoji označeni igralci. Klikni za profil, ali primerjaj dva.</div>
    <div class="ml-sl-grid">
      ${rows.map(({it,p})=>{
        if(!p) return `<div class="ml-sl-card ml-sl-missing">
          <div class="ml-pname">${it.name}</div><div class="ml-pteam">${it.team}</div>
          <div class="ml-note" style="margin:4px 0 0">${flagOf(it.country)} ${it.age.toUpperCase()} — ni naloženo</div>
          <button class="ml-sl-x" onclick="mlRemoveFromShortlist('${it.country}','${it.name.replace(/'/g,"\\'")}','${it.team.replace(/'/g,"\\'")}')">✕</button></div>`;
        const c = colorOf(it.country);
        return `<div class="ml-sl-card" style="--pc:${c}" onclick="mlShortlistProfile('${it.country}','${it.name.replace(/'/g,"\\'")}','${it.team.replace(/'/g,"\\'")}','${it.age}')">
          <button class="ml-sl-x" onclick="event.stopPropagation();mlRemoveFromShortlist('${it.country}','${it.name.replace(/'/g,"\\'")}','${it.team.replace(/'/g,"\\'")}')">✕</button>
          <div class="ml-sl-flag">${flagOf(it.country)} ${it.age.toUpperCase()}</div>
          <div class="ml-pname">${p.name}</div>
          <div class="ml-pteam">${p.team}</div>
          <div class="ml-sl-stats">
            <span><b style="color:${c}">${p.ppg.toFixed(1)}</b> t</span>
            <span><b style="color:${c}">${p.rpg.toFixed(1)}</b> s</span>
            <span><b style="color:${c}">${p.apg.toFixed(1)}</b> a</span>
            <span><b style="color:${c}">${p.indexpg.toFixed(1)}</b> idx</span>
          </div>
        </div>`;
      }).join('')}
    </div>`;
}
function mlRemoveFromShortlist(country,name,team){
  let list = mlGetShortlist().filter(x=>!(x.country===country&&x.name===name&&x.team===team));
  mlSaveShortlist(list);
  mlRenderShortlist();
  mlUpdateShortlistBadge();
}
function mlShortlistProfile(country,name,team,age){
  // poskrbi pravi age v state, da profil najde igralca
  if(BOX_CFG[country]){ BOX_CFG[country].S.age = age; }
  boxProfile(country,name,team);
}

/* ===== PRIMERJAVA dveh igralcev ===== */
let _ML_COMPARE = [];
function mlOpenCompare(){
  const list = mlGetShortlist();
  // privzeto prva dva
  _ML_COMPARE = list.slice(0,2).map(it=>({...it}));
  mlRenderCompare();
}
function mlRenderCompare(){
  const list = mlGetShortlist();
  const players = _ML_COMPARE.map(it=>({it, p: mlFindPlayer(it.country,it.name,it.team,it.age)})).filter(x=>x.p);
  const flagOf = c => BOX_CFG[c]?.flag || (c==='si'?'🇸🇮':'');
  const colorOf = c => BOX_CFG[c]?.c1 || '#3bd6c6';
  const body = document.getElementById('ml-modal-body');
  // izbirnik igralcev
  const picker = (slot)=>`<select class="ml-cmp-pick" onchange="mlCmpPick(${slot},this.value)">
    ${list.map((it,i)=>`<option value="${i}"${_ML_COMPARE[slot]&&_ML_COMPARE[slot].name===it.name&&_ML_COMPARE[slot].team===it.team?' selected':''}>${flagOf(it.country)} ${it.name} (${it.team})</option>`).join('')}
  </select>`;

  let inner;
  if(players.length<2){
    inner = `<div class="ml-empty">Za primerjavo izberi dva igralca s shortlista.</div>`;
  } else {
    const [A,B] = players;
    const c1=colorOf(A.it.country), c2=colorOf(B.it.country);
    const stat = (label,key,dec=1)=>{
      const va=A.p[key]||0, vb=B.p[key]||0;
      const aWin=va>vb, bWin=vb>va;
      return `<tr>
        <td class="ml-cmp-a ${aWin?'win':''}">${va.toFixed(dec)}</td>
        <td class="ml-cmp-lbl">${label}</td>
        <td class="ml-cmp-b ${bWin?'win':''}">${vb.toFixed(dec)}</td>
      </tr>`;
    };
    const pct = (label,key)=>{
      const va=A.p[key]||0, vb=B.p[key]||0, aWin=va>vb, bWin=vb>va;
      return `<tr>
        <td class="ml-cmp-a ${aWin?'win':''}">${va}%</td>
        <td class="ml-cmp-lbl">${label}</td>
        <td class="ml-cmp-b ${bWin?'win':''}">${vb}%</td></tr>`;
    };
    inner = `
      <div class="ml-cmp-head">
        <div class="ml-cmp-player" style="--pc:${c1}">
          <div class="ml-cmp-pname">${A.p.name}</div>
          <div class="ml-cmp-pteam">${flagOf(A.it.country)} ${A.p.team} · ${A.it.age.toUpperCase()}</div>
        </div>
        <div class="ml-cmp-vs">VS</div>
        <div class="ml-cmp-player" style="--pc:${c2};text-align:right">
          <div class="ml-cmp-pname">${B.p.name}</div>
          <div class="ml-cmp-pteam">${flagOf(B.it.country)} ${B.p.team} · ${B.it.age.toUpperCase()}</div>
        </div>
      </div>
      <table class="ml-cmp-table">
        ${stat('Točke','ppg')}
        ${stat('Skoki','rpg')}
        ${stat('Asistence','apg')}
        ${stat('Indeks','indexpg')}
        ${stat('Ukradene','spg')}
        ${stat('Blokade','bpg')}
        ${stat('Minute','mpg')}
        ${pct('Met za 2','fg2')}
        ${pct('Met za 3','fg3')}
        ${pct('Prosti meti','ft')}
        ${stat('Tekem','gp',0)}
        ${stat('Max točk','ptsMax',0)}
      </table>
      <div class="ml-note" style="text-align:center;margin-top:8px">Obarvano = boljši v tej kategoriji. Različne lige niso neposredno primerljive (raven se razlikuje).</div>
    `;
  }

  body.innerHTML = `
    <div class="ml-prof-head"><div><h3 class="ml-prof-name">Primerjava</h3>
      <div class="ml-prof-meta">Izberi dva igralca</div></div></div>
    <div class="ml-cmp-pickers">
      <div>${picker(0)}</div>
      <div>${picker(1)}</div>
    </div>
    ${inner}
  `;
  pokaziOverlay('ml-modal');
}
function mlCmpPick(slot, idx){
  const list = mlGetShortlist();
  _ML_COMPARE[slot] = {...list[+idx]};
  mlRenderCompare();
}

// Trend graf točk skozi sezono (SVG)
function boxTrendChart(games, cfg){
  const pts = games.map(g=>g.pts);
  if(pts.length<3) return '';
  const W=300, H=90, pad=8;
  const max = Math.max(...pts, 1);
  const avg = pts.reduce((a,b)=>a+b,0)/pts.length;
  const stepX = (W-2*pad)/(pts.length-1);
  const y = v => H-pad - (v/max)*(H-2*pad);
  const pathD = pts.map((v,i)=>`${i===0?'M':'L'}${(pad+i*stepX).toFixed(1)},${y(v).toFixed(1)}`).join(' ');
  const dots = pts.map((v,i)=>`<circle cx="${(pad+i*stepX).toFixed(1)}" cy="${y(v).toFixed(1)}" r="2.5" fill="${cfg.c2}"/>`).join('');
  const avgY = y(avg).toFixed(1);
  return `
    <div class="ml-section-title" style="font-size:.95rem"><span class="dot" style="background:${cfg.c1}"></span>Točke skozi sezono</div>
    <div class="ml-trend-wrap">
      <svg viewBox="0 0 ${W} ${H}" class="ml-trend-svg" preserveAspectRatio="none">
        <line x1="${pad}" y1="${avgY}" x2="${W-pad}" y2="${avgY}" stroke="var(--mut)" stroke-width="1" stroke-dasharray="3 3" opacity="0.5"/>
        <path d="${pathD}" fill="none" stroke="${cfg.c2}" stroke-width="2"/>
        ${dots}
      </svg>
      <div class="ml-trend-lbl"><span>povpr. ${avg.toFixed(1)}</span><span>max ${max}</span></div>
    </div>`;
}

// Radar profil — igralec vs povprečje lige (5 osi)
function boxRadar(p, allPlayers, cfg){
  // primerjava z ligo: percentil po vsaki metriki
  const qual = allPlayers.filter(x=>x.gp>=4);
  const pct = (val, key) => {
    const vals = qual.map(x=>x[key]).sort((a,b)=>a-b);
    const below = vals.filter(v=>v<val).length;
    return vals.length? below/vals.length : 0.5;
  };
  const axes = [
    {k:'ppg', label:'Točke'},
    {k:'rpg', label:'Skoki'},
    {k:'apg', label:'Asist.'},
    {k:'indexpg', label:'Indeks'},
    {k:'spg', label:'Obramba'},  // ukradene kot proxy za obrambo
  ];
  const vals = axes.map(ax=>Math.max(0.05, pct(p[ax.k], ax.k)));
  const cx=110, cy=100, R=72;
  const n=axes.length;
  const pt = (i, r) => {
    const ang = -Math.PI/2 + (2*Math.PI*i/n);
    return [cx + Math.cos(ang)*R*r, cy + Math.sin(ang)*R*r];
  };
  // mreža (3 obroči)
  let grid='';
  [0.33,0.66,1].forEach(r=>{
    const poly = axes.map((_,i)=>pt(i,r).map(v=>v.toFixed(1)).join(',')).join(' ');
    grid += `<polygon points="${poly}" fill="none" stroke="var(--border)" stroke-width="1"/>`;
  });
  // osi + oznake
  let spokes='', labels='';
  axes.forEach((ax,i)=>{
    const [x,y]=pt(i,1);
    spokes += `<line x1="${cx}" y1="${cy}" x2="${x.toFixed(1)}" y2="${y.toFixed(1)}" stroke="var(--border)" stroke-width="1"/>`;
    const [lx,ly]=pt(i,1.18);
    labels += `<text x="${lx.toFixed(1)}" y="${ly.toFixed(1)}" font-size="9" fill="var(--sub)" text-anchor="middle" dominant-baseline="middle">${ax.label}</text>`;
  });
  // igralčev poligon
  const poly = vals.map((r,i)=>pt(i,r).map(v=>v.toFixed(1)).join(',')).join(' ');
  const dots = vals.map((r,i)=>{const[x,y]=pt(i,r);return `<circle cx="${x.toFixed(1)}" cy="${y.toFixed(1)}" r="2.5" fill="${cfg.c1}"/>`;}).join('');
  return `
    <div class="ml-section-title" style="font-size:.95rem"><span class="dot" style="background:${cfg.c1}"></span>Profil (percentil v ligi)</div>
    <div class="ml-note" style="margin-top:-6px">Kako izstopa po vsaki kategoriji glede na ligo. Bližje robu = boljši.</div>
    <div class="ml-radar-wrap">
      <svg viewBox="0 0 220 200" class="ml-radar-svg">
        ${grid}${spokes}${labels}
        <polygon points="${poly}" fill="${cfg.c1}" fill-opacity="0.25" stroke="${cfg.c1}" stroke-width="2"/>
        ${dots}
      </svg>
    </div>`;
}

function drawMladi(){
  const wrap = document.getElementById('ml-wrap');
  const c = mlCat();
  if(!c){ wrap.innerHTML = `<div class="ml-empty">Ni podatkov.</div>`; return; }
  const allRows = mlRows();
  // qualified = dovolj tekem za stabilno primerjavo (za z-score baze)
  const qual = allRows.filter(r=>r.gp>=ML_MIN_GP);

  // baze za z-score
  const ligaZ = mlStats(qual.map(r=>r.ppg));
  // po ekipi
  const byTeam = {}; qual.forEach(r=>{(byTeam[r.teamId]=byTeam[r.teamId]||[]).push(r.ppg);});
  const teamZ = {}; Object.entries(byTeam).forEach(([t,v])=>teamZ[t]=mlStats(v));
  // po letniku
  const byYear = {}; qual.forEach(r=>{(byYear[r.born]=byYear[r.born]||[]).push(r.ppg);});
  const yearZ = {}; Object.entries(byYear).forEach(([y,v])=>yearZ[y]=mlStats(v));

  // izračunaj z-score na vsako vrstico
  allRows.forEach(r=>{
    r._zLiga = ligaZ.sd ? (r.ppg-ligaZ.mu)/ligaZ.sd : 0;
    const tz = teamZ[r.teamId]; r._zTeam = tz&&tz.sd ? (r.ppg-tz.mu)/tz.sd : 0;
    const yz = yearZ[r.born];   r._zYear = yz&&yz.sd ? (r.ppg-yz.mu)/yz.sd : 0;
  });

  // letnik options
  const years = [...new Set(allRows.map(r=>r.born).filter(Boolean))].sort();
  const youngestYear = years.length ? Math.max(...years.map(Number)) : null;
  // ekipa options
  const teams = Object.entries(c.teams).map(([id,t])=>({id,name:t.name})).sort((a,b)=>a.name.localeCompare(b.name,'sl'));

  // filtriraj prikaz
  let rows = allRows.slice();
  if(_ML_STATE.born!=='all') rows = rows.filter(r=>r.born===_ML_STATE.born);
  if(_ML_STATE.team!=='all') rows = rows.filter(r=>String(r.teamId)===_ML_STATE.team);

  const sortKey = _ML_STATE.sort;
  rows.sort((a,b)=>{
    if(sortKey==='ppg') return b.ppg-a.ppg;
    if(sortKey==='zLiga') return b._zLiga-a._zLiga;
    if(sortKey==='zTeam') return b._zTeam-a._zTeam;
    if(sortKey==='zYear') return b._zYear-a._zYear;
    if(sortKey==='gp') return b.gp-a.gp;
    return b.ppg-a.ppg;
  });

  // === prospekti: mladi nad kategorijo (najmlajši letniki, dovolj tekem) ===
  let prospects = [];
  if(years.length>=2){
    const youngThreshold = Math.min(...years.map(Number)); // najmlajši
    // vzemi vse, ki so mlajši od najstarejšega letnika, z >=ML_MIN_GP tekem
    const oldestYear = Math.min(...years.map(Number)); // numerično najmanjši = najstarejši rojeni? ne
    // letnik 2008 = najstarejši (U18), 2010/2011 = mlajši -> večja številka = mlajši
    const maxY = Math.max(...years.map(Number));
    prospects = qual.filter(r=>Number(r.born) >= maxY-0 && Number(r.born) > (Number(years[0])))
      .sort((a,b)=>b._zYear-a._zYear);
    // bolje: mladi = letnik strogo večji od mediane letnikov v ligi
    const allYearsNum = qual.map(r=>Number(r.born)).sort((a,b)=>a-b);
    const medianY = allYearsNum[Math.floor(allYearsNum.length/2)];
    prospects = qual.filter(r=>Number(r.born) > medianY)
      .sort((a,b)=>b.ppg-a.ppg).slice(0,6);
  }

  const segFin = _ML_STATE.segment==='finals';
  const ageKeys = Object.keys(_ML_MANIFEST.ages);
  const curAge = _ML_AGES[_ML_STATE.age];
  const rankKeys = curAge ? Object.keys(curAge.ranks) : [];
  const hasFinals = (c.finals||[]).length>0;

  wrap.innerHTML = `
    ${mlCountrySeg()}
    <div class="ml-hero">
      <h2>${c.label}</h2>
      <p>Kdo izstopa med mladimi. Skozi celo sezono se beležijo predvsem <b>točke</b>, zato so te glavna mera; poln boxscore (skoki, asistence, met) obstaja le na zaključnem turnirju.</p>
    </div>

    ${ageKeys.length>1 ? `
    <div class="ml-ctrls">
      <div class="ml-seg ml-cat-seg">
        ${ageKeys.map(k=>`<button class="${_ML_STATE.age===k?'active':''}" onclick="mlSetAge('${k}')">${_ML_MANIFEST.ages[k].label}</button>`).join('')}
      </div>
    </div>` : ''}

    ${rankKeys.length>1 ? `
    <div class="ml-ctrls">
      <div class="ml-seg ml-rank-seg">
        ${rankKeys.map(rk=>`<button class="${_ML_STATE.rank===rk?'active':''}" onclick="mlSetRank('${rk}')">${mlRankLabel(rk)}</button>`).join('')}
      </div>
    </div>` : ''}

    <div class="ml-ctrls">
      <div class="ml-seg">
        <button class="${!segFin?'active':''}" onclick="mlSet('segment','regular')">${mlSegLabel('regular')}</button>
        <button class="${segFin?'active':''}" onclick="mlSet('segment','finals')"${hasFinals?'':' disabled style="opacity:.4;cursor:not-allowed"'}>${mlSegLabel('finals')}</button>
      </div>
    </div>
    <div class="ml-ctrls">
      <select onchange="mlSet('born',this.value)">
        <option value="all"${_ML_STATE.born==='all'?' selected':''}>Vsi letniki</option>
        ${years.map(y=>`<option value="${y}"${_ML_STATE.born===y?' selected':''}>Letnik ${y}${Number(y)===youngestYear?' (najmlajši)':''}</option>`).join('')}
      </select>
      <select onchange="mlSet('team',this.value)">
        <option value="all"${_ML_STATE.team==='all'?' selected':''}>Vse ekipe</option>
        ${teams.map(t=>`<option value="${t.id}"${_ML_STATE.team===t.id?' selected':''}>${t.name}</option>`).join('')}
      </select>
      <select onchange="mlSet('sort',this.value)">
        <option value="ppg"${sortKey==='ppg'?' selected':''}>Sortiraj: točke/tekmo</option>
        <option value="zLiga"${sortKey==='zLiga'?' selected':''}>Sortiraj: nad ligo</option>
        <option value="zTeam"${sortKey==='zTeam'?' selected':''}>Sortiraj: nad ekipo</option>
        <option value="zYear"${sortKey==='zYear'?' selected':''}>Sortiraj: nad letnikom</option>
        <option value="gp"${sortKey==='gp'?' selected':''}>Sortiraj: št. tekem</option>
      </select>
    </div>

    ${prospects.length && _ML_STATE.born==='all' && _ML_STATE.team==='all' ? `
      <div class="ml-section-title"><span class="dot"></span>Mladi nad kategorijo</div>
      <div class="ml-note">Igralci iz mlajših letnikov, ki redno produkirajo med starejšimi — najbolj zanimivi za spremljanje.</div>
      <div class="ml-prospect-grid">
        ${prospects.map(r=>`
          <div class="ml-prospect" onclick="mlProfile(${r.pid})">
            <span class="ml-born-badge">${r.born}</span>
            <div class="ml-pname">${r.name}</div>
            <div class="ml-pteam">${r.team}</div>
            <div class="ml-pstat"><b>${r.ppg.toFixed(1)}</b><span>točk / tekmo</span></div>
            <div class="ml-pz">+${r._zYear.toFixed(1)}σ nad svojim letnikom · ${nTekem(r.gp)}</div>
          </div>`).join('')}
      </div>` : ''}

    <div class="ml-section-title"><span class="dot"></span>Lestvica izstopajočih${_ML_STATE.born!=='all'?` — letnik ${_ML_STATE.born}`:''}</div>
    <div class="ml-note"><span class="ml-star">*</span> = majhen vzorec (manj kot ${nTekem(ML_MIN_GP)}), z-score jemlji z rezervo. σ = standardni odklon nad povprečjem.</div>
    ${rows.length ? `
    <div class="ml-table-wrap">
      <table class="ml-table">
        <thead><tr>
          <th>#</th><th>Igralec</th><th>Let.</th><th class="ml-c-gp">T</th><th>TČ</th>
          <th>nad ligo</th><th class="ml-c-z">nad ekipo</th><th class="ml-c-z">nad letn.</th>
        </tr></thead>
        <tbody>
          ${rows.map((r,i)=>{
            const small = r.gp<ML_MIN_GP;
            const young = Number(r.born)===youngestYear;
            return `<tr onclick="mlProfile(${r.pid})">
              <td class="ml-rank">${i+1}</td>
              <td><div class="ml-pl-cell"><div><div class="ml-pl-name">${r.name}${small?'<span class="ml-star" title="majhen vzorec">*</span>':''}</div><div class="ml-pl-team">${r.team}</div></div></div></td>
              <td><span class="ml-yr${young?' young':''}">${r.born||'—'}</span></td>
              <td class="ml-c-gp">${r.gp}</td>
              <td class="ml-ppg">${r.ppg.toFixed(1)}</td>
              <td>${mlZBadge(r._zLiga)}</td>
              <td class="ml-c-z">${mlZBadge(r._zTeam)}</td>
              <td class="ml-c-z">${mlZBadge(r._zYear)}</td>
            </tr>`;
          }).join('')}
        </tbody>
      </table>
    </div>` : `<div class="ml-empty">Ni igralcev za izbrane filtre.</div>`}
  `;
}

function mlZBadge(z){
  if(z==null||isNaN(z)) return '<span class="ml-zbadge lo">—</span>';
  const cls = z>=1.5?'hi':(z>=0.6?'mid':'lo');
  const sign = z>=0?'+':'';
  return `<span class="ml-zbadge ${cls}">${sign}${z.toFixed(1)}σ</span>`;
}

function mlSet(key,val){
  _ML_STATE[key]=val;
  drawMladi();
}

async function mlSetAge(age){
  if(_ML_STATE.age===age) return;
  _ML_STATE.age = age;
  // ob menjavi starosti ponastavi rang + filtre
  _ML_STATE.rank = '1.A';
  _ML_STATE.born = 'all';
  _ML_STATE.team = 'all';
  _ML_STATE.segment = 'regular';
  const ok = await mlEnsureAge(age);
  if(ok) drawMladi();
}

function mlSetRank(rank){
  if(_ML_STATE.rank===rank) return;
  _ML_STATE.rank = rank;
  // ob menjavi ranga ponastavi filtre (ekipe/letniki drugačni)
  _ML_STATE.born = 'all';
  _ML_STATE.team = 'all';
  // če nov rang nima finals, preklopi na regular
  const c = mlCat();
  if(_ML_STATE.segment==='finals' && (!c || !(c.finals||[]).length)) _ML_STATE.segment='regular';
  drawMladi();
}

function mlProfile(pid){
  const rows = mlRows();
  const r = rows.find(x=>x.pid===pid);
  if(!r) return;
  // baze za primerjavo
  const qual = rows.filter(x=>x.gp>=ML_MIN_GP);
  const ligaZ = mlStats(qual.map(x=>x.ppg));
  const teamMates = qual.filter(x=>x.teamId===r.teamId).map(x=>x.ppg);
  const teamZ = mlStats(teamMates);
  const yearMates = qual.filter(x=>x.born===r.born).map(x=>x.ppg);
  const yearZ = mlStats(yearMates);

  const pctVsLiga = ligaZ.mu? Math.min(100,Math.round(r.ppg/ (ligaZ.mu*2) *100)) : 50;
  const pctVsTeam = teamZ.mu? Math.min(100,Math.round(r.ppg/ (teamZ.mu*2) *100)) : 50;
  const pctVsYear = yearZ.mu? Math.min(100,Math.round(r.ppg/ (yearZ.mu*2) *100)) : 50;

  // trend graf (točke po krogih)
  const trend = (r.trend||[]).slice();
  const trendSvg = mlTrendSvg(trend);

  // dnevnik tekem: kronološko (po datumu), z rezultatom in zmago/porazom
  const games = trend.slice().sort((a,b)=>{
    const da = a.d||'', db = b.d||'';
    if(da && db) return da.localeCompare(db);
    return (a.r||0)-(b.r||0);
  });
  const fmtDate = d => {
    if(!d) return '—';
    const p = d.split('-'); // YYYY-MM-DD
    return p.length===3 ? `${p[2]}.${p[1]}.` : d;
  };
  const oppHtml = games.length ? `
    <div class="ml-section-title" style="font-size:.95rem"><span class="dot"></span>Tekme</div>
    <div class="ml-note" style="margin-top:-6px">Vse tekme po vrsti: datum, rezultat, in točke igralca.</div>
    <div class="ml-games">
      ${games.map(g=>{
        const hasRes = g.ts!=null && g.os!=null;
        const win = g.w===true, loss = g.w===false;
        const wl = win?'Z':(loss?'P':'');
        const score = hasRes ? `${g.ts}:${g.os}` : '—';
        return `<div class="ml-game-row">
          <span class="ml-game-date">${fmtDate(g.d)}</span>
          <span class="ml-game-wl ${win?'w':(loss?'l':'')}">${wl||'·'}</span>
          <span class="ml-game-opp">${g.home?'':'@ '}${g.opp}</span>
          <span class="ml-game-score">${score}</span>
          <span class="ml-game-pts">${g.pts}<small>t</small></span>
        </div>`;
      }).join('')}
    </div>` : '';

  const small = r.gp<ML_MIN_GP;
  let boxHtml = '';
  if(r.hasBox && r.box){
    const b=r.box;
    const fg2 = b.fg2a? Math.round(b.fg2m/b.fg2a*100):0;
    const fg3 = b.fg3a? Math.round(b.fg3m/b.fg3a*100):0;
    const ft  = b.fta?  Math.round(b.ftm/b.fta*100):0;
    boxHtml = `
      <div class="ml-section-title" style="font-size:.95rem;margin-top:18px"><span class="dot"></span>Poln boxscore (turnir, ${nTekem(b.g)})</div>
      <table class="ml-box-table">
        <tr><td>Minute / tekmo</td><td>${b.mpg}</td></tr>
        <tr><td>Skoki / tekmo</td><td>${b.rpg}</td></tr>
        <tr><td>Asistence / tekmo</td><td>${b.apg}</td></tr>
        <tr><td>Ukradene / tekmo</td><td>${b.spg}</td></tr>
        <tr><td>Bloki / tekmo</td><td>${b.bpg}</td></tr>
        <tr><td>Izgubljene / tekmo</td><td>${b.topg}</td></tr>
        <tr><td>PIR / tekmo</td><td>${b.pir}</td></tr>
        <tr><td>Met za 2 / 3 / PM</td><td>${fg2}% / ${fg3}% / ${ft}%</td></tr>
      </table>`;
  } else {
    boxHtml = `<div class="ml-note" style="margin-top:16px">Poln boxscore za tega igralca ni na voljo (igral le v rednem delu, kjer se beležijo samo točke).</div>`;
  }

  document.getElementById('ml-modal-body').innerHTML = `
    <div class="ml-prof-head">
      <div>
        <h3 class="ml-prof-name">${r.name}${small?'<span class="ml-star">*</span>':''}</h3>
        <div class="ml-prof-meta">${r.team} · letnik ${r.born||'—'} · ${nTekem(r.gp)} (${_ML_STATE.segment==='finals'?'turnir':'redni del'})</div>
      </div>
    </div>
    <div class="ml-prof-stats">
      <div class="ml-prof-stat"><b>${r.ppg.toFixed(1)}</b><span>točk / tekmo</span></div>
      <div class="ml-prof-stat"><b>${r.ptsMax}</b><span>največ v tekmi</span></div>
      <div class="ml-prof-stat"><b>${r.ptsTotal}</b><span>skupaj točk</span></div>
    </div>

    <div class="ml-section-title" style="font-size:.95rem"><span class="dot"></span>Točke skozi sezono</div>
    <div class="ml-trend">${trendSvg}</div>

    <div class="ml-section-title" style="font-size:.95rem"><span class="dot"></span>Kako izstopa</div>
    <div class="ml-cmp-row"><span class="ml-cmp-lbl">Nad ligo</span><div class="ml-cmp-bar"><i style="width:${pctVsLiga}%"></i></div><span class="ml-cmp-val">${mlZBadge(ligaZ.sd?(r.ppg-ligaZ.mu)/ligaZ.sd:0)}</span></div>
    <div class="ml-cmp-row"><span class="ml-cmp-lbl">Nad ekipo</span><div class="ml-cmp-bar"><i style="width:${pctVsTeam}%"></i></div><span class="ml-cmp-val">${mlZBadge(teamZ.sd?(r.ppg-teamZ.mu)/teamZ.sd:0)}</span></div>
    <div class="ml-cmp-row"><span class="ml-cmp-lbl">Nad letnikom</span><div class="ml-cmp-bar"><i style="width:${pctVsYear}%"></i></div><span class="ml-cmp-val">${mlZBadge(yearZ.sd?(r.ppg-yearZ.mu)/yearZ.sd:0)}</span></div>

    ${oppHtml}

    ${boxHtml}
  `;
  pokaziOverlay('ml-modal');
}

function mlTrendSvg(trend){
  if(!trend.length) return '<div class="ml-note">Ni podatkov za trend.</div>';
  const W=520,H=120,pad=18;
  const pts = trend.map(t=>t.pts);
  const maxP = Math.max(...pts,1);
  const n = trend.length;
  const x = i => pad + (n<=1?0:(i/(n-1))*(W-2*pad));
  const y = v => H-pad - (v/maxP)*(H-2*pad);
  let path='', dots='';
  trend.forEach((t,i)=>{
    path += (i===0?'M':'L')+x(i).toFixed(1)+' '+y(t.pts).toFixed(1)+' ';
    dots += `<circle cx="${x(i).toFixed(1)}" cy="${y(t.pts).toFixed(1)}" r="3" fill="var(--teal2)"><title>${t.d||('krog '+t.r)}: ${t.pts} t. vs ${t.opp||''}</title></circle>`;
  });
  // povprečje črta
  const avg = pts.reduce((a,b)=>a+b,0)/n;
  const avgY = y(avg).toFixed(1);
  return `<svg viewBox="0 0 ${W} ${H}" preserveAspectRatio="none" xmlns="http://www.w3.org/2000/svg">
    <line x1="${pad}" y1="${avgY}" x2="${W-pad}" y2="${avgY}" stroke="var(--border2)" stroke-dasharray="4 4"/>
    <text x="${W-pad}" y="${avgY-4}" text-anchor="end" font-size="9" fill="var(--mut)" font-family="var(--fs)">⌀ ${avg.toFixed(1)}</text>
    <path d="${path}" fill="none" stroke="var(--teal)" stroke-width="2" stroke-linejoin="round"/>
    ${dots}
  </svg>`;
}

function closeMlModal(){
  skrijOverlay('ml-modal');
}
