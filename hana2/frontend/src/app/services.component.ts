import { Component } from '@angular/core';
import { RevealDirective, TiltDirective, SplitDirective, ScrubDirective } from './directives';
@Component({ selector: 'app-services', standalone: true, imports: [RevealDirective, TiltDirective, SplitDirective, ScrubDirective], template: `
<section id="services" class="dark"><div class="wrap"><h2 appSplit>Signature <span class="gold">Services</span></h2>
<p appScrub style="max-width:560px">A curated selection. Please confirm current treatments and pricing with our team.</p>
<div class="sv">@for (s of list; track s.t; let i = $index) { <div class="card" appReveal appTilt [delay]="i"><img [src]="s.img" [alt]="s.t" loading="lazy"><div><h3>{{s.t}}</h3><p>{{s.p}}</p></div></div> }</div>
<div class="nums">@for (n of nums; track n.l) { <div appReveal><b class="gold" appReveal [n]="n.v">0</b>{{n.l}}</div> }</div></div></section>` })
export class ServicesComponent {
  list = [
    { t: 'Herbal Scalp Ritual', p: 'A slow, soothing ritual that begins with a gentle scalp cleanse and flows into a relaxing massage with herbal‑inspired care. Made for tired minds and scalps that deserve a little kindness.', img: 'https://images.unsplash.com/photo-1595476108010-b4d1f102b1b1?auto=format&fit=crop&q=75&w=900' },
    { t: 'Hair Wellness Treatment', p: 'A nourishing treatment chosen to suit your hair type and your goals after a friendly consultation, so every step feels personal and purposeful, from the first rinse to the final finish.', img: 'https://images.unsplash.com/photo-1770576568718-6747e3d85de8?auto=format&fit=crop&q=75&w=900' },
    { t: 'Styling & Finish', p: 'From a clean, confident cut to a soft, polished finish, our mirrored stations in warm wood and terracotta make your final look feel as luxurious as the care that came before.', img: 'https://images.unsplash.com/photo-1580618672591-eb180b1a973f?auto=format&fit=crop&q=75&w=900' }];
  nums = [{ v: 4, l: 'Core values' }, { v: 3, l: 'Care spaces' }, { v: 100, l: '% attentive' }];
}
