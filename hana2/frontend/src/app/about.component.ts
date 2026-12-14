import { Component } from '@angular/core';
import { RevealDirective, TiltDirective, SplitDirective, ScrubDirective } from './directives';
@Component({ selector: 'app-about', standalone: true, imports: [RevealDirective, TiltDirective, SplitDirective, ScrubDirective], template: `
<section id="about"><div class="wrap two"><div appReveal><h2 appSplit>Care that begins <span class="gold">at the root</span></h2>
<p appScrub>Hana Hair &amp; Skin, by Rays, is a Korean herbal touch hair care studio in Nanganallur, Chennai, built on one simple belief: beautiful hair begins at the scalp. Inspired by Korean traditions that care for the scalp the way we care for skin, every visit is slow, gentle and deeply personal.</p><p appScrub>We lean on natural, herbal‑inspired ingredients and the calm rhythm of skilled hands, so cleansing, massage and nourishing care feel as soothing as they look. There is no rush here. We listen first, then we begin.</p>
<p appScrub>Our studio is designed in warm ivory, terracotta and natural wood, with marble underfoot and candle‑soft lighting overhead, so stepping inside feels like exhaling. Whether you come for a scalp ritual, a wellness treatment or a fresh finish, you leave feeling cared for, confident and a little bit royal.</p><p><a class="btn" href="#contact">Visit Us</a></p></div>
<div class="arch" appReveal appTilt><img src="assets/lounge.jpg" alt="Hana reception lounge" loading="lazy"></div></div>
<div class="wrap vals">
@for (v of vals; track v.t; let i = $index) { <div class="v" appReveal appTilt [delay]="i"><svg viewBox="0 0 48 48"><path [attr.d]="v.d"/></svg><h3>{{v.t}}</h3><p>{{v.p}}</p></div> }
</div></section>` })
export class AboutComponent {
  vals = [
    { t: 'Natural Ingredients', p: 'Herbal‑inspired care chosen to be gentle on your hair and scalp, because what touches your roots should feel as kind as it smells.', d: 'M8 40C8 18 22 8 40 8c0 18-10 32-32 32zM8 40L28 20' },
    { t: 'Scalp Care', p: 'Healthy hair grows from a healthy scalp, so every treatment begins with thoughtful cleansing and soothing massage where it matters most.', d: 'M24 4v8M24 36v8M4 24h8M36 24h8M10 10l6 6M32 32l6 6M38 10l-6 6M16 32l-6 6M18 24a6 6 0 1 0 12 0a6 6 0 1 0-12 0' },
    { t: 'Strong Roots', p: 'Nourishing routines and patient aftercare advice, designed to help your hair feel stronger, fuller and more resilient over time.', d: 'M24 4v36M24 40l-8 6M24 40l8 6M24 22l-10-8M24 28l10-8' },
    { t: 'Royal You', p: 'Every guest is welcomed like royalty, with warm hospitality, unhurried attention and a space made to help you feel radiant.', d: 'M6 36l4-20 9 10 5-14 5 14 9-10 4 20zM8 42h32' }];
}
