import { AfterViewInit, Component, ElementRef, NgZone, OnDestroy, ViewChild, inject } from '@angular/core';
import * as THREE from 'three';
import { OrbitControls } from 'three/examples/jsm/controls/OrbitControls.js';
import { RoomEnvironment } from 'three/examples/jsm/environments/RoomEnvironment.js';
import { RevealDirective, SplitDirective, ScrubDirective } from './directives';

@Component({ selector: 'app-crown3d', standalone: true, imports: [RevealDirective, SplitDirective, ScrubDirective], template: `
<section id="royal" class="dark"><div class="wrap two">
<div appReveal><p class="eyebrow">Royal You</p><h2 appSplit>Every guest, <span class="gold">crowned</span></h2>
<p appScrub>Our crown is more than a symbol. It reflects how we want you to feel when you leave: cared for, confident and a little bit regal.</p>
<p class="hint">✦ Drag the crown to turn it</p></div>
<div class="stage" #stage appReveal></div></div></section>` })
export class Crown3dComponent implements AfterViewInit, OnDestroy {
  @ViewChild('stage', { static: true }) stage!: ElementRef<HTMLDivElement>;
  private zone = inject(NgZone);
  private renderer?: THREE.WebGLRenderer; private raf = 0; private visible = false;
  private ro?: ResizeObserver; private io?: IntersectionObserver;

  ngAfterViewInit() { this.zone.runOutsideAngular(() => this.init()); }

  private init() {
    const el = this.stage.nativeElement;
    const scene = new THREE.Scene();
    const camera = new THREE.PerspectiveCamera(40, 1, 0.1, 50); camera.position.set(0, 1.3, 5);
    const r = this.renderer = new THREE.WebGLRenderer({ antialias: true, alpha: true });
    r.setPixelRatio(Math.min(devicePixelRatio, 2)); r.toneMapping = THREE.ACESFilmicToneMapping; r.toneMappingExposure = 1.1;
    el.appendChild(r.domElement);
    const pm = new THREE.PMREMGenerator(r); scene.environment = pm.fromScene(new RoomEnvironment(), 0.04).texture;
    const sun = new THREE.DirectionalLight(0xfff0d0, 2.2); sun.position.set(3, 5, 4); scene.add(sun);

    const gold = new THREE.MeshStandardMaterial({ color: 0xd8b36b, metalness: 1, roughness: 0.22 });
    const gem = (c: number) => new THREE.MeshStandardMaterial({ color: c, metalness: 0.3, roughness: 0.08, emissive: c, emissiveIntensity: 0.25 });
    const crown = new THREE.Group();
    const profile = [[1.0, 0], [1.1, 0.05], [1.1, 0.55], [1.0, 0.6], [0.95, 0.55], [0.95, 0.05]].map(([x, y]) => new THREE.Vector2(x, y));
    crown.add(new THREE.Mesh(new THREE.LatheGeometry(profile, 64), gold));
    for (const y of [0.03, 0.57]) { const t = new THREE.Mesh(new THREE.TorusGeometry(1.08, 0.045, 16, 80), gold); t.rotation.x = Math.PI / 2; t.position.y = y; crown.add(t); }
    const n = 8;
    for (let i = 0; i < n; i++) {
      const a = i / n * Math.PI * 2, h = i % 2 ? 0.55 : 0.85, x = Math.sin(a) * 1.02, z = Math.cos(a) * 1.02;
      const cone = new THREE.Mesh(new THREE.ConeGeometry(0.17, h, 24), gold); cone.position.set(x, 0.6 + h / 2, z); crown.add(cone);
      const ball = new THREE.Mesh(new THREE.SphereGeometry(0.1, 24, 16), gold); ball.position.set(x, 0.6 + h + 0.05, z); crown.add(ball);
      const g = new THREE.Mesh(new THREE.OctahedronGeometry(0.09), gem(i % 2 ? 0xb98568 : 0xf5ebdd)); g.position.set(Math.sin(a + Math.PI / n) * 1.12, 0.3, Math.cos(a + Math.PI / n) * 1.12); crown.add(g);
    }
    crown.position.y = -0.2; crown.rotation.x = 0.18; scene.add(crown);

    const pts = new Float32Array(300 * 3);
    for (let i = 0; i < 300; i++) { const v = new THREE.Vector3().randomDirection().multiplyScalar(2 + Math.random() * 1.5); pts.set([v.x, v.y, v.z], i * 3); }
    const g = new THREE.BufferGeometry(); g.setAttribute('position', new THREE.BufferAttribute(pts, 3));
    const dust = new THREE.Points(g, new THREE.PointsMaterial({ color: 0xd8b36b, size: 0.035, transparent: true, opacity: 0.8 })); scene.add(dust);

    const ctl = new OrbitControls(camera, r.domElement);
    ctl.enableZoom = false; ctl.enablePan = false; ctl.enableDamping = true; ctl.autoRotate = true; ctl.autoRotateSpeed = 2.2; ctl.target.set(0, 0.5, 0);

    const resize = () => { const w = el.clientWidth, h = el.clientHeight; r.setSize(w, h); camera.aspect = w / h; camera.updateProjectionMatrix(); };
    this.ro = new ResizeObserver(resize); this.ro.observe(el); resize();
    const clock = new THREE.Clock();
    const loop = () => {
      if (!this.visible) return;
      const t = clock.getElapsedTime(); crown.position.y = -0.2 + Math.sin(t * 1.2) * 0.08; dust.rotation.y = t * 0.05;
      ctl.update(); r.render(scene, camera); this.raf = requestAnimationFrame(loop);
    };
    this.io = new IntersectionObserver(([e]) => { this.visible = e.isIntersecting; if (this.visible) { cancelAnimationFrame(this.raf); loop(); } });
    this.io.observe(el);
  }

  ngOnDestroy() { cancelAnimationFrame(this.raf); this.ro?.disconnect(); this.io?.disconnect(); this.renderer?.dispose(); }
}
