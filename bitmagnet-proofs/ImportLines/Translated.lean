module
public import Aeneas
@[expose] public section
open Aeneas Aeneas.Std Result ControlFlow Error
namespace bitmagnet_import_lines

inductive Line where
| Whole : alloc.vec.Vec Std.U8 → Line
| TooLong : Line

structure Cutter where
  longest : Std.Usize
  held : alloc.vec.Vec Std.U8
  is_too_long : Bool

def Cutter.new (longest : Std.Usize) : Result Cutter := do
  ok { longest, held := (alloc.vec.Vec.new Std.U8), is_too_long := false }

def Cutter.line (self : Cutter) : Result Line := do
  if self.is_too_long
  then ok Line.TooLong
  else ok (Line.Whole self.held)

def Cutter.push
  (self : Cutter) (byte : Std.U8) : Result ((Option Line) × Cutter) := do
  if byte = 10#u8
  then
    let next ← Cutter.new self.longest
    let (ended, self1) := core.mem.replace self next
    let l ← Cutter.line ended
    ok (some l, self1)
  else
    let i := alloc.vec.Vec.len self.held
    if i < self.longest
    then
      let v ← alloc.vec.Vec.push self.held byte
      ok (none, { self with held := v })
    else ok (none, { self with is_too_long := true })

def Cutter.end (self : Cutter) : Result (Option Line) := do
  if self.is_too_long
  then let l ← Cutter.line self
       ok (some l)
  else
    let b ← alloc.vec.Vec.is_empty self.held
    if b
    then ok none
    else let l ← Cutter.line self
         ok (some l)

end bitmagnet_import_lines
