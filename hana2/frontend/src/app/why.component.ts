import { Component } from '@angular/core';
import { RevealDirective, SplitDirective, ScrubDirective, TiltDirective } from './directives';

@Component({ selector: 'app-why', standalone: true, imports: [RevealDirective, SplitDirective, ScrubDirective, TiltDirective], template: `
<section id="why"><div class="wrap faqwrap rev">
<div><p class="eyebrow dk">Why choose Hana</p><h2 appSplit>Care that feels like <span class="gold">coming home</span></h2>
<p appScrub class="intro">At Hana, hair care is not a quick stop. It is a quiet, restorative pause built around you, your scalp and the way you want to feel when you walk back out into the day.</p>
<div class="reasons">@for (r of reasons; track r.t; let i = $index) { <div class="reason" appReveal [delay]="i"><b class="gold">0{{i + 1}}</b><div><h3>{{r.t}}</h3><p>{{r.p}}</p></div></div> }</div>
<a class="btn" href="#appointments">Book Your Visit</a></div>
<div class="collage" appReveal appTilt><div class="c1"><img src="assets/doors.jpg" alt="Hana studio entrance" loading="lazy"></div><div class="c2"><img src="assets/corridor.jpg" alt="Hana studio corridor" loading="lazy"></div><i class="orb"></i></div>
</div></section>` })
export class WhyComponent {
  reasons = [
    { t: 'A scalp‑first approach', p: 'We treat your scalp the way skincare lovers treat their face, with patience, attention and gentle products, because healthy‑looking hair is built from the roots up.' },
    { t: 'Herbal touch, Korean inspiration', p: 'Our rituals draw on the calm, careful spirit of Korean herbal hair care, pairing natural‑ingredient thinking with the slow, mindful touch that makes the experience so special.' },
    { t: 'A space made for calm', p: 'Warm lighting, natural textures and soft earthy colours create a quiet retreat from the busy city outside, so you can truly switch off while we take care of you.' },
    { t: 'Personal attention, always', p: 'We listen first. Tell us your concerns and goals, and our team will suggest care that suits you, never a one‑size‑fits‑all routine.' }];
}
