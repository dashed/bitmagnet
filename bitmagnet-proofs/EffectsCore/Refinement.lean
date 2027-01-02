module
public import EffectsCore.Proof.Sim
/-!
# L6 Trace Refinement of `Bitmagnet.Effects.Spec` by `bitmagnet_effects_core`

Proves forward simulation and full trace refinement between the Aeneas-translated
Rust `bitmagnet-effects-core` crate (`EffectKernel`) and the independent abstract
specification (`EffectsCore/Spec.lean`):

1. `effects_init_refines_spec`: `EffectKernel::new` establishes `Refines` with `Spec.init`.
2. `effects_step_refines_spec`: every single translated Rust operation refines `Spec.step`
   with identical abstract observable decision and preserves `Refines`.
3. `effects_every_history_refines_spec`: for EVERY finite operation history `ops : List Op`
   within machine-word capacity, executing `ops` on the translated Rust `EffectKernel`
   never panics or overflows, preserves `Refines`, yields the EXACT same sequence of
   abstract observable decisions as `Spec.run`, and reflects every abstract safety
   invariant back onto the concrete Rust state.
-/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet.Effects

namespace bitmagnet_effects_core

/-- **Initial-state refinement:** `EffectKernel::new` succeeds without panic and establishes
the state refinement relation `Refines` with `Spec.init`. -/
theorem effects_init_refines_spec (granted : CapMask) (budget : EffectBudget) :
    EffectKernel.new granted budget ⦃ k =>
      Refines k (Spec.init (absCapMask granted) (absBudget budget)) ⦄ :=
  EffectKernel.new_spec granted budget

/-- **Single-step forward simulation:** for every concrete kernel state `k` refining abstract
state `s` with machine-word headroom, every translated Rust operation `op` succeeds without
panic/overflow, emits the exact same abstract observable decision as `Spec.step`, and preserves
`Refines`. -/
theorem effects_step_refines_spec {k : EffectKernel} {s : AbsKernel}
    (h : Refines k s) (hroom : HasRoom s) (op : Op) :
    k.execOp op ⦃ res =>
      absDecision res.1 = (Spec.step s (absOp op)).1 ∧
      Refines res.2 (Spec.step s (absOp op)).2 ⦄ :=
  EffectKernel.execOp_spec h hroom op

/-- **Full history trace refinement:** for EVERY initial capability mask `granted`, EVERY
`budget`, and EVERY finite operation history `ops : List Op` fitting within `Usize.max` and
`U64.max`, running the Aeneas-translated Rust `EffectKernel` from `EffectKernel::new`:
- succeeds without panic or arithmetic overflow,
- emits the EXACT same sequence of observable decisions as `Spec.run`,
- preserves the refinement relation `Refines` with `Spec.run`, and
- reflects every abstract safety invariant (conservation, monotonic capability attenuation,
  bounded in-flight/permits/dispatches, exact active-table permit sum, and abandoned=uncertain)
  onto the concrete Rust `EffectKernel`. -/
theorem effects_every_history_refines_spec (granted : CapMask) (budget : EffectBudget)
    (ops : List Op) (hsize : ops.length ≤ Usize.max) (hu64 : ops.length + 1 ≤ U64.max) :
    (do
      let k0 ← EffectKernel.new granted budget
      k0.execHistory ops) ⦃ res =>
      let s0 := Spec.init (absCapMask granted) (absBudget budget)
      let absRun := Spec.run s0 (ops.map absOp)
      res.1.map absDecision = absRun.1 ∧
      Refines res.2 absRun.2 ∧
      Spec.Invariant absRun.2 ⦄ := by
  apply spec_bind (effects_init_refines_spec granted budget)
  intro k0 hk0
  have hrun := EffectKernel.execHistory_spec hk0 ops
    (by simp [Spec.init]; omega)
    (by simp [Spec.init]; omega)
    (by simp [Spec.init]; omega)
    (by simp [Spec.init]; exact hsize)
  apply spec_mono hrun
  rintro ⟨ds, kf⟩ ⟨hds, hkf⟩
  exact ⟨hds, hkf, hkf.inv⟩

end bitmagnet_effects_core
