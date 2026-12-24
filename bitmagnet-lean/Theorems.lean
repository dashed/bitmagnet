module

import Lean
import all Lean.Util.CollectAxioms

/-!
Prints a line of JSON for each promise of the modules that it is given: a public theorem that is
written out in the source, with the axioms that its proof rests on. `campaigns.py theorems` compares
them with `campaigns.txt`, and so does `campaigns.py proofs`, which runs this in `bitmagnet-proofs`.

A definition is not a promise, but it gets a line too if it rests on an axiom that is not one of the
usual three, or if the compiled program would run other code than what the theorems are about.
-/

open Lean

def usual : List Name := [``propext, ``Classical.choice, ``Quot.sound]

/-- What the compiler may put in the place of a definition. -/
def replaced (env : Environment) (name : Name) : Bool :=
  (Compiler.getImplementedBy? env name).isSome || isExtern env name ||
    (Compiler.CSimp.ext.getState env).map.contains name

/-- The axioms below `name`. A file that begins with `module` keeps its proofs to itself, so that not all of
Mathlib has to be in memory. For what such a library has, these are the axioms that Lean noted when it
compiled it. The proofs in `modules` are always gone through. -/
def axiomsOf (env : Environment) (modules : List Name) (name : Name) : List Name :=
  let noted (env : Environment) (used : Name) : Option (Array Name) := do
    let index ← env.getModuleIdxFor? used
    guard (env.header.isModule && !modules.contains env.header.moduleNames[index.toNat]!)
    let notes := exportedAxiomsExt.getModuleEntries env index
    let (_, axioms) ← notes.binSearch (used, #[]) fun a b => Name.quickLt a.1 b.1
    return axioms
  (CollectAxioms.runM env (CollectAxioms.collectAndGet noted name)).toList

def report (modules : List Name) : CoreM Unit := do
  let env ← getEnv
  for (name, info) in env.constants.map₁.toList do
    let some index := env.getModuleIdxFor? name | continue
    let home := env.header.moduleNames[index.toNat]!
    unless modules.contains home do continue
    let axioms := axiomsOf env modules name
    -- What Lean makes by itself, such as `Plan.mk.injEq`, has no place in the source.
    let written := (← findDeclarationRanges? name).isSome && !env.isProjectionFn name
    let promise := info matches .thmInfo _ && written && !isPrivateName name
    let replaced := written && replaced env name
    if promise || replaced || axioms.any (!usual.contains ·) then
      IO.println <| Json.compress <| .mkObj [
        ("name", toString (privateToUserName name)),
        ("module", toString home),
        ("theorem", promise),
        ("replaced", replaced),
        ("axioms", toJson (axioms.map toString |>.mergeSort))]

public def main (modules : List String) : IO Unit := do
  initSearchPath (← findSysroot)
  let modules := modules.map String.toName
  let isModule ← modules.allM fun name => return (← readModuleData (← findOLean name)).1.isModule
  let env ← importModules (modules.toArray.map ({ module := ·, importAll := true })) {}
    (level := if isModule then .exported else .private)
  let _ ← (report modules).toIO { fileName := "", fileMap := default } { env := env.setExporting false }
