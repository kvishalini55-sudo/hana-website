import { Component, signal } from '@angular/core';
import { RevealDirective, SplitDirective, TiltDirective } from './directives';
@Component({ selector: 'app-gallery', standalone: true, imports: [RevealDirective, SplitDirective, TiltDirective], template: `
<section id="gallery"><div class="wrap"><h2 appSplit>Inside <span class="gold">Hana</span></h2>
<div class="ring"><div>@for (g of imgs; track g; let i = $index) { <img [src]="'assets/' + g + '.jpg'" alt="" [style.--i]="i" (click)="open.set(g)"> }</div></div>
<div class="gal">@for (g of imgs; track g) { <img appReveal appTilt [src]="'assets/' + g + '.jpg'" [alt]="g" loading="lazy" (click)="open.set(g)"> }</div>
<div class="tst">@for (i of [1,2,3]; track i) { <div appReveal>“Testimonial placeholder – add genuine customer reviews here.”</div> }</div></div></section>
@if (open(); as g) { <div id="lb" class="on" (click)="open.set(null)"><img [src]="'assets/' + g + '.jpg'" alt=""></div> }` })
export class GalleryComponent {
  imgs = ['corridor', 'niche', 'wash', 'styling-b', 'doors', 'lounge', 'treatment'];
  open = signal<string | null>(null);
}
