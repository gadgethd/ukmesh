import {useState} from 'react';
import {Link} from 'react-router';
import {SitePageHeader} from './shared/SitePageHeader.js';
import {NavigationIcon} from './shared/SiteNavigation.js';
import {observerRegistrationLink} from '../config/site.js';
import './reference.css';

const topics=[
 ['Radio setup','Get help pairing a radio or choosing a board.','Radio guides','/docs','settings'],
 ['Observer account','Register a repeater or connect a new observer.','Become an observer',observerRegistrationLink(),'register'],
 ['Website problem','Include the page address, your browser and what you expected to happen.','Report a problem','mailto:ukmesh@proton.me?subject=UK%20Mesh%20website','activity'],
 ['Automated access','Automated collection, scraping and bulk downloads require written permission. Describe the data you need and how you plan to use it.','Request permission','mailto:ukmesh@proton.me?subject=UK%20Mesh%20data%20request','lock'],
] as const;
export function ContactPage(){
 const [copied,set]=useState('');
 return <div className="ref-page">
  <SitePageHeader title="Contact" subtitle="UK Mesh"/>
  <h2>Contact UK Mesh</h2>
  <div className="ref-contact">
    <div>
      <section><h3>Direct contact</h3>
       <p>For account support or a private message, contact the UK Mesh operator.</p>
       {['ukmesh@proton.me','sudogadget'].map((item,i)=><div key={item} className="ref-detail">
        <div><small>{i?'Personal Discord username':'Email address'}</small>{i?<strong>{item}</strong>:<a href={'mailto:'+item}>{item}</a>}</div>
        <button type="button" aria-label={i?'Copy Discord username':'Copy email address'} className="site-btn site-btn--ghost" onClick={async()=>{try{await navigator.clipboard.writeText(item);set(item)}catch{set('failed')}}}>{copied===item?'Copied':'Copy'}</button>
       </div>)}
       {copied==='failed'&&<p role="status">Select the address or username to copy it manually.</p>}
      </section>
      <section className="ref-community"><h3><NavigationIcon name="community"/>MeshCore community Discord</h3>
        <p>Join the public server to compare radio setups and ask other operators for help.</p>
        <a href="https://meshcore.gg/">Join the community server ↗</a></section>
    </div>
    <section><h3>Help by topic</h3>{topics.map(([name,desc,label,to,icon])=><div className="ref-topic" key={name}>
      <NavigationIcon name={icon}/><div><h4>{name}</h4><p>{desc}</p>
      {to.startsWith('/')?<Link to={to}>{label} →</Link>:<a href={to}>{label} ↗</a>}</div>
    </div>)}</section>
  </div>
 </div>
}
