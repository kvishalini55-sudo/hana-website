import { Component, signal } from '@angular/core';
import { RevealDirective, SplitDirective, TiltDirective } from './directives';

@Component({ selector: 'app-faq', standalone: true, imports: [RevealDirective, SplitDirective, TiltDirective], template: `
<section id="faqs" style="background:var(--sand)"><div class="wrap faqwrap">
<div class="collage" appReveal appTilt><div class="c1"><img src="assets/treatment.jpg" alt="Hana treatment area" loading="lazy"></div><div class="c2"><img src="assets/styling-b.jpg" alt="Hana styling stations" loading="lazy"></div><i class="orb"></i></div>
<div><p class="eyebrow dk">Frequently asked questions</p><h2 appSplit>Got questions? We’ve got <span class="gold" style="filter:brightness(.85)">answers!</span></h2>
<div class="acc">@for (f of faqs; track f.q; let i = $index) {
 <div class="ai" [class.open]="open() === i" appReveal [delay]="i"><button (click)="open.set(open() === i ? -1 : i)"><span>{{i + 1}}. {{f.q}}</span><svg viewBox="0 0 24 24"><path d="M6 9l6 6 6-6"/></svg></button>
 <div class="ans"><p>{{f.a}}</p></div></div> }</div></div></div></section>` })
export class FaqComponent {
  open = signal(0);
  faqs = [
    { q: 'What makes Hana different from a regular salon?', a: 'Hana is built around Korean herbal touch hair care, which means we begin with your scalp rather than the style. Treatments are unhurried, personal and guided by natural, herbal‑inspired thinking, in a calm studio designed to feel more like a spa than a busy salon floor. Our aim is simple: that you leave feeling cared for, relaxed and confident.' },
    { q: 'What is Korean herbal hair care?', a: 'It is an approach that treats the scalp with the same patience and attention as skin, using gentle cleansing, soothing massage and herbal‑inspired care. Healthy hair starts at the roots, so the focus is on keeping the scalp comfortable and balanced. Our team will happily explain each step of your treatment before we begin.' },
    { q: 'Do you offer haircuts or styling services?', a: 'Yes. Along with our scalp and wellness treatments, our Styling & Finish service covers cuts and polished finishing at our mirrored styling stations. Because services can change, please message us on WhatsApp to confirm the current styling menu and what suits you best.' },
    { q: 'How do I book an appointment?', a: 'The easiest way is the appointment form on this page: choose your service, date and preferred time and it opens in WhatsApp for you to send. You can also tap the green WhatsApp button, or the gold calendar button, to reach us directly. Our team will confirm your slot by phone, email or WhatsApp.' },
    { q: 'Do I need a consultation or any preparation?', a: 'No special preparation is needed. When you book, tell us about your hair and scalp concerns, how your hair usually behaves and anything you would like to improve. We will talk it through when you arrive and suggest the treatment that feels right for you.' },
    { q: 'Is the care suitable for everyone?', a: 'We choose care to suit each guest, so please tell us about any allergies, sensitivities or scalp conditions when you book. For any medical concern, we always recommend speaking with your doctor as well. Our treatments are about care and wellbeing, not medical treatment.' },
    { q: 'Where are you located?', a: 'We are in Nanganallur, Chennai. For directions, parking advice and our current opening hours, message us on WhatsApp at +91 99945 76950 and we will be glad to help.' }];
}
