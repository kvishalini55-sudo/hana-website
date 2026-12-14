import { Component } from '@angular/core';
import { FormsModule } from '@angular/forms';
import { RevealDirective, SplitDirective, ScrubDirective, TiltDirective } from './directives';

@Component({ selector: 'app-booking', standalone: true, imports: [FormsModule, RevealDirective, SplitDirective, ScrubDirective, TiltDirective], template: `
<section id="appointments" style="background:var(--sand)"><div class="wrap two" style="align-items:start">
<div class="apimg" appReveal appTilt><i class="ring3d"></i><i class="ring3d r2"></i>
  <div class="arch"><img src="assets/niche.jpg" alt="Hana treatment corner" loading="lazy"></div></div>
<div><h2 appSplit>Schedule your <span class="gold" style="filter:brightness(.8)">appointment</span> today!</h2>
<p appScrub style="margin:.8rem 0 1.5rem">Send a request and it opens in WhatsApp. Press send there and our team will confirm your slot.</p>
<form appReveal ngNativeValidate (ngSubmit)="book()">
<label class="fld f">Full Name<input name="name" [(ngModel)]="a.name" placeholder="Enter full name…" required></label>
<label class="fld">Email Address (Optional)<input name="email" type="email" [(ngModel)]="a.email" placeholder="e.g. name@example.com"></label>
<label class="fld">Phone Number<input name="phone" type="tel" pattern="[0-9+ ]{10,15}" [(ngModel)]="a.phone" placeholder="Enter 10-digit number…" required></label>
<label class="fld">Select Location<select name="location" [(ngModel)]="a.location"><option>Nanganallur, Chennai</option></select></label>
<label class="fld">Select Service<select name="service" [(ngModel)]="a.service">@for (s of services; track s) { <option>{{s}}</option> }</select></label>
<label class="fld">Select Date<input name="date" type="date" [min]="today" [(ngModel)]="a.date" required></label>
<label class="fld">Select Time<select name="time" [(ngModel)]="a.time"><option>Morning</option><option>Afternoon</option><option>Evening</option></select></label>
<button class="btn f">Send on WhatsApp</button>
@if (wa) { <a class="btn wab f" [href]="wa" target="_blank" rel="noopener">WhatsApp did not open? Tap here</a> }</form></div></div></section>

` })
export class BookingComponent {
  today = new Date().toLocaleDateString('en-CA');
  services = ['Herbal Scalp Ritual', 'Hair Wellness Treatment', 'Styling & Finish', 'Not sure yet'];
  blank = () => ({ location: 'Nanganallur, Chennai', service: this.services[0], time: 'Morning' } as any);
  a: any = this.blank(); wa = '';
  book() {
    const d = this.a;
    const text = ['Hello Hana Hair & Skin, I would like an appointment.', `Name: ${d.name}`, `Phone: ${d.phone}`, d.email ? `Email: ${d.email}` : '',
      `Location: ${d.location}`, `Service: ${d.service}`, `Date: ${d.date} (${d.time})`].filter(Boolean).join('\n');
    this.wa = 'https://wa.me/919994576950?text=' + encodeURIComponent(text);
    window.open(this.wa, '_blank', 'noopener');
  }
}
