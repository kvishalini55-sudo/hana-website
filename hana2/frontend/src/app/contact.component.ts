import { Component } from '@angular/core';
import { FormsModule } from '@angular/forms';
import { RevealDirective, SplitDirective } from './directives';

@Component({ selector: 'app-contact', standalone: true, imports: [FormsModule, RevealDirective, SplitDirective], template: `
<section id="contact" class="cta"><h2 appSplit>Your crown <span class="gold">awaits</span></h2>
<p class="loc rv" appReveal>📍 Hana Hair &amp; Skin · Nanganallur, Chennai &nbsp;|&nbsp; 💬 <a href="https://wa.me/919994576950" target="_blank" rel="noopener">+91 99945 76950</a></p>
<form appReveal style="max-width:700px;margin:auto" ngNativeValidate (ngSubmit)="enquire()"><input name="n" [(ngModel)]="c.name" placeholder="Name" required><input name="e" type="email" [(ngModel)]="c.email" placeholder="Email" required>
<textarea class="f" name="m" [(ngModel)]="c.message" rows="4" placeholder="Message" required></textarea>
<button class="btn f">Send on WhatsApp</button>
@if (wa) { <a class="btn wab f" [href]="wa" target="_blank" rel="noopener">WhatsApp did not open? Tap here</a> }</form></section>` })
export class ContactComponent {
  c: any = {}; wa = '';
  enquire() {
    this.wa = 'https://wa.me/919994576950?text=' + encodeURIComponent(`Name: ${this.c.name}\nEmail: ${this.c.email}\n${this.c.message}`);
    window.open(this.wa, '_blank', 'noopener');
  }
}
