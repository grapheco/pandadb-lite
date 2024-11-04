package org.grapheco.pandadb.util

object LoanPattern {
  def withResource[R <: AutoCloseable, A](resource: R)(f: R => A): A = {
    try {
      f(resource)
    } finally {
      if (resource != null) resource.close()
    }
  }
}
