import { Component, HostListener } from '@angular/core';
import { MagnetDirective } from './directives';
@Component({ selector: 'app-hero', standalone: true, imports: [MagnetDirective], template: `
<header class="hero" id="home"><div class="bgi" id="par"></div>
@for (p of petals; track $index) { <i class="petal" [style]="p"></i> }
<div><p class="t">Korean Herbal Touch · Hair Care</p>
<h1><span class="hl"><span class="gold">Hana</span></span><br><span class="hl"><span style="animation-delay:.2s">Hair &amp; Skin</span></span></h1>
<p class="lead">Rooted in nature, tended by hand. Scalp rituals and hair care inspired by Korean herbal tradition, in a calm, candle‑lit space in Nanganallur.</p>
<a class="btn" appMagnet href="#appointments">Book Appointment</a><a class="btn o" appMagnet href="#services">Explore Services</a></div></header>
<div class="mq"><div>@for (i of [1,2,3,4]; track i) { @for (v of values; track v) { <span>{{v}}</span>✦ } }</div></div>` })
export class HeroComponent {
  @HostListener('window:pointermove', ['$event']) mv(e: PointerEvent) {
    const h = document.querySelector<HTMLElement>('.hero'); h?.style.setProperty('--mx', String(e.clientX / innerWidth - .5)); h?.style.setProperty('--my', String(e.clientY / innerHeight - .5));
  }
  values = ['Natural Ingredients', 'Scalp Care', 'Strong Roots', 'Royal You'];
  petals = Array.from({ length: 14 }, () =>
    `left:${Math.random() * 100}%;animation-duration:${9 + Math.random() * 10}s;animation-delay:-${Math.random() * 15}s`);
}
