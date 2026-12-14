import { Component } from '@angular/core';
import { RevealDirective, TiltDirective, SplitDirective } from './directives';
@Component({ selector: 'app-looks', standalone: true, imports: [RevealDirective, TiltDirective, SplitDirective], template: `
<section><div class="wrap"><h2 appSplit>Hair we love to care for</h2>
<div class="looks">@for (p of photos; track p.src) { <div class="look" appReveal [delay]="$index"><div class="tl" appTilt><img [src]="p.src" [alt]="p.alt" loading="lazy"></div></div> }</div>
<p class="mid"><a class="btn" href="#appointments">Book Appointment</a></p></div></section>` })
export class LooksComponent {
  photos = [
    { src: 'https://images.unsplash.com/photo-1700760934268-8aa0ef52ce0a?auto=format&fit=crop&q=75&w=900', alt: 'Stylist cutting hair with scissors' },
    { src: 'https://images.unsplash.com/photo-1522337360788-8b13dee7a37e?auto=format&fit=crop&q=75&w=900', alt: 'Woman with long hair' },
    { src: 'https://images.unsplash.com/photo-1614020863825-28a0bb7e3c3c?auto=format&fit=crop&q=75&w=900', alt: 'Auburn hair tied in a knot' },
    { src: 'https://images.unsplash.com/photo-1785456283212-338f5bc44d50?auto=format&fit=crop&q=75&w=900', alt: 'Long wavy blonde and brunette hair' },
  ];
}
